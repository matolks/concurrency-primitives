#include "channel.h"

typedef struct select_waiter {
    pthread_mutex_t lock;
    pthread_cond_t cond;
    bool signaled;
} select_waiter_t;

typedef struct select_waiter_node {
    select_waiter_t* waiter;
    struct select_waiter_node* next;
    channel_t* channel;
    bool registered;
} select_waiter_node_t;

// Checks whether a channel already appeared earlier in the select list
static bool channel_seen_before(select_t* channel_list, size_t end, channel_t* channel){
    for(size_t i = 0; i < end; i++){
        if(channel_list[i].channel == channel){
            return true;
        }
    }
    return false;
}

// Wakes any channel_select calls that are waiting on this channel
static void notify_select_waiters(channel_t* channel){
    if(channel == NULL){
        return;
    }
    // Walk through the channel's select waiter linked list
    for(select_waiter_node_t* node = channel->select_waiters; node != NULL; node = node->next){
        select_waiter_t* waiter = node->waiter;
        if(waiter == NULL){
            continue;
        }
        pthread_mutex_lock(&waiter->lock); // Lock the waiter so signaled and the condition variable are changed safely
        waiter->signaled = true;
        pthread_cond_signal(&waiter->cond); // Signal one waiting channel_select thread
        pthread_mutex_unlock(&waiter->lock); // Unlock the waiter after updating its state
    }
}

// Removes this channel_select call's waiter nodes from all channels
static void unregister_select_waiter(select_waiter_node_t* nodes, size_t channel_count){
    for(size_t i = 0; i < channel_count; i++){
        select_waiter_node_t* target = &nodes[i];
        channel_t* channel = target->channel;
        if(channel == NULL || !target->registered){
            continue;
        }
        pthread_mutex_lock(&channel->lock);
        // Pointer-to-pointer allows removing the head node without special-case code
        select_waiter_node_t** current = &channel->select_waiters;
        while (*current != NULL){
            if(*current == target){
                *current = target->next;
                if(channel->select_waiter_count > 0){
                    channel->select_waiter_count--;
                }
                target->next = NULL;
                target->registered = false;
                break;
            }
            current = &(*current)->next;
        }
        pthread_mutex_unlock(&channel->lock);
    }
}

// Registers this channel_select call as a waiter on each unique channel
static enum channel_status register_select_waiter(select_t* channel_list, size_t channel_count, select_waiter_t* waiter, select_waiter_node_t* nodes){
    for(size_t i = 0; i < channel_count; i++){
        channel_t* channel = channel_list[i].channel;
        if(channel == NULL){
            unregister_select_waiter(nodes, i);
            return GENERIC_ERROR;
        }
        // Skip duplicate channels so the same select waiter is only registered once per channel
        if(channel_seen_before(channel_list, i, channel)){
            nodes[i].waiter = NULL;
            nodes[i].channel = NULL;
            nodes[i].next = NULL;
            nodes[i].registered = false;
            continue;
        }
        nodes[i].waiter = waiter;
        nodes[i].channel = channel;
        nodes[i].next = NULL;
        nodes[i].registered = false;
        // Insert at the front of the channel's select waiter list
        pthread_mutex_lock(&channel->lock);
        nodes[i].next = channel->select_waiters;
        channel->select_waiters = &nodes[i];
        channel->select_waiter_count++;
        nodes[i].registered = true;
        pthread_mutex_unlock(&channel->lock);
    }
    return SUCCESS;
}

// Tries one non-blocking pass through the select list
static enum channel_status try_select_once(select_t* channel_list, size_t channel_count, size_t* selected_index){
    for(size_t i = 0; i < channel_count; i++){ // Check channels in order because select must choose the first ready operation
        select_t* select = &channel_list[i];
        channel_t* channel = select->channel;
        if(channel == NULL){
            *selected_index = i;
            return GENERIC_ERROR;
        }
        pthread_mutex_lock(&channel->lock); // Lock this channel before checking closed state or changing the buffer
        if(channel->closed){
            *selected_index = i;
            pthread_mutex_unlock(&channel->lock);
            return CLOSED_ERROR;
        }
        // Handle receive operations
        if(select->dir == RECV){
            if(buffer_current_size(channel->buffer) > 0){
                void* message = NULL;
                if(buffer_remove(channel->buffer, &message) != BUFFER_SUCCESS){
                    *selected_index = i;
                    pthread_mutex_unlock(&channel->lock);
                    return GENERIC_ERROR;
                }
                select->data = message;
                pthread_cond_signal(&channel->send);
                notify_select_waiters(channel);
                *selected_index = i;
                pthread_mutex_unlock(&channel->lock);
                return SUCCESS;
            }
        } else if(select->dir == SEND){ // Handle send operations
            if(buffer_current_size(channel->buffer) < buffer_capacity(channel->buffer)){
                if(buffer_add(channel->buffer, select->data) != BUFFER_SUCCESS){
                    *selected_index = i;
                    pthread_mutex_unlock(&channel->lock);
                    return GENERIC_ERROR;
                }
                pthread_cond_signal(&channel->receive);
                notify_select_waiters(channel);
                *selected_index = i;
                pthread_mutex_unlock(&channel->lock);
                return SUCCESS;
            }
        } else {
            // Any direction other than SEND or RECV is invalid
            *selected_index = i;
            pthread_mutex_unlock(&channel->lock);
            return GENERIC_ERROR;
        }
        pthread_mutex_unlock(&channel->lock);
    }
    // Nothing was ready, so need to wait
    return CHANNEL_EMPTY;
}

// Creates a new channel and initializes its buffer, lock, conditions, and select list
channel_t* channel_create(size_t size){
    channel_t* channel = malloc(sizeof(channel_t));
    if(channel == NULL){
        return NULL;
    }
    channel->buffer = buffer_create(size);
    if(channel->buffer == NULL){
        free(channel);
        return NULL;
    }
    if(pthread_mutex_init(&channel->lock, NULL) != 0){
        buffer_free(channel->buffer);
        free(channel);
        return NULL;
    }
    if(pthread_cond_init(&channel->send, NULL) != 0){
        pthread_mutex_destroy(&channel->lock);
        buffer_free(channel->buffer);
        free(channel);
        return NULL;
    }
    if(pthread_cond_init(&channel->receive, NULL) != 0){
        pthread_cond_destroy(&channel->send);
        pthread_mutex_destroy(&channel->lock);
        buffer_free(channel->buffer);
        free(channel);
        return NULL;
    }
    channel->closed = false;
    channel->select_waiters = NULL;
    channel->select_waiter_count = 0;
    return channel;
}

// Sends data to the channel and blocks while the buffer is full
enum channel_status channel_send(channel_t* channel, void* data){
    if(channel == NULL){
        return GENERIC_ERROR;
    }
    pthread_mutex_lock(&channel->lock);
    // Use while because pthread_cond_wait can wake up even if the buffer is still full
    while (buffer_current_size(channel->buffer) == buffer_capacity(channel->buffer)){
        if(channel->closed){
            pthread_mutex_unlock(&channel->lock);
            return CLOSED_ERROR;
        }
        // Unlock the mutex while sleeping and locks it again before returning
        pthread_cond_wait(&channel->send, &channel->lock);
    }
    if(channel->closed){
        pthread_mutex_unlock(&channel->lock);
        return CLOSED_ERROR;
    }
    if(buffer_add(channel->buffer, data) != BUFFER_SUCCESS){
        pthread_mutex_unlock(&channel->lock);
        return GENERIC_ERROR;
    }
    pthread_cond_signal(&channel->receive);
    notify_select_waiters(channel);
    pthread_mutex_unlock(&channel->lock);
    return SUCCESS;
}

// Receives data from the channel and blocks while the buffer is empty
enum channel_status channel_receive(channel_t* channel, void** data){
    if(channel == NULL || data == NULL){
        return GENERIC_ERROR;
    }
    pthread_mutex_lock(&channel->lock);
    // Use while because pthread_cond_wait can wake up even if the buffer is still empty
    while (buffer_current_size(channel->buffer) == 0){
        if(channel->closed){
            pthread_mutex_unlock(&channel->lock);
            return CLOSED_ERROR;
        }
        // Unlock the mutex while sleeping and locks it again before returning
        pthread_cond_wait(&channel->receive, &channel->lock);
    }
    if(channel->closed && buffer_current_size(channel->buffer) == 0){
        pthread_mutex_unlock(&channel->lock);
        return CLOSED_ERROR;
    }
    if(buffer_remove(channel->buffer, data) != BUFFER_SUCCESS){
        pthread_mutex_unlock(&channel->lock);
        return GENERIC_ERROR;
    }
    pthread_cond_signal(&channel->send);
    notify_select_waiters(channel);
    pthread_mutex_unlock(&channel->lock);
    return SUCCESS;
}

// Sends data without blocking and returns immediately if the buffer is full
enum channel_status channel_non_blocking_send(channel_t* channel, void* data){
    if(channel == NULL){
        return GENERIC_ERROR;
    }
    pthread_mutex_lock(&channel->lock);
    if(channel->closed){
        pthread_mutex_unlock(&channel->lock);
        return CLOSED_ERROR;
    }
    if(buffer_add(channel->buffer, data) == BUFFER_SUCCESS){
        pthread_cond_signal(&channel->receive);
        notify_select_waiters(channel);
        pthread_mutex_unlock(&channel->lock);
        return SUCCESS;
    } else {
        pthread_mutex_unlock(&channel->lock);
        return CHANNEL_FULL;
    }
}

// Receives data without blocking and returns immediately if the buffer is empty
enum channel_status channel_non_blocking_receive(channel_t* channel, void** data){
    if(channel == NULL || data == NULL){
        return GENERIC_ERROR;
    }
    pthread_mutex_lock(&channel->lock);
    if(channel->closed && buffer_current_size(channel->buffer) == 0){
        pthread_mutex_unlock(&channel->lock);
        return CLOSED_ERROR;
    }
    if(buffer_remove(channel->buffer, data) == BUFFER_SUCCESS){
        pthread_cond_signal(&channel->send);
        notify_select_waiters(channel);
        pthread_mutex_unlock(&channel->lock);
        return SUCCESS;
    } else {
        pthread_mutex_unlock(&channel->lock);
        return CHANNEL_EMPTY;
    }
}

// Closes the channel and wakes all blocked send, receive, and select operations
enum channel_status channel_close(channel_t* channel){
    if(channel == NULL){
        return GENERIC_ERROR;
    }
    pthread_mutex_lock(&channel->lock);
    if(channel->closed){
        pthread_mutex_unlock(&channel->lock);
        return CLOSED_ERROR;
    }
    channel->closed = true;
    // Broadcast to all blocked senders because they must wake and return CLOSED_ERROR
    pthread_cond_broadcast(&channel->send);
    // Broadcast to all blocked receivers because they must wake and return CLOSED_ERROR
    pthread_cond_broadcast(&channel->receive);
    notify_select_waiters(channel);
    pthread_mutex_unlock(&channel->lock);
    return SUCCESS;
}

// Destroys a channel only if it has already been closed
enum channel_status channel_destroy(channel_t* channel){
    if(channel == NULL){
        return GENERIC_ERROR;
    }
    pthread_mutex_lock(&channel->lock);
    if(!channel->closed){
        pthread_mutex_unlock(&channel->lock);
        return DESTROY_ERROR;
    }
    pthread_mutex_unlock(&channel->lock);
    pthread_cond_destroy(&channel->send);
    pthread_cond_destroy(&channel->receive);
    pthread_mutex_destroy(&channel->lock);
    buffer_free(channel->buffer);
    free(channel);
    return SUCCESS;
}

// Selects the first channel that can send or receive, blocking if none are ready
enum channel_status channel_select(select_t* channel_list, size_t channel_count, size_t* selected_index){
    if(channel_list == NULL || selected_index == NULL || channel_count == 0){
        return GENERIC_ERROR;
    }
    // Try once before blocking so select returns immediately if a channel is already ready
    enum channel_status status = try_select_once(channel_list, channel_count, selected_index);
    if(status != CHANNEL_EMPTY){
        return status;
    }
    select_waiter_t waiter;
    if(pthread_mutex_init(&waiter.lock, NULL) != 0){
        return GENERIC_ERROR;
    }
    if(pthread_cond_init(&waiter.cond, NULL) != 0){
        pthread_mutex_destroy(&waiter.lock);
        return GENERIC_ERROR;
    }
    waiter.signaled = false;
    select_waiter_node_t* nodes = calloc(channel_count, sizeof(select_waiter_node_t));
    if(nodes == NULL){
        pthread_cond_destroy(&waiter.cond);
        pthread_mutex_destroy(&waiter.lock);
        return GENERIC_ERROR;
    }
    // Register this waiter so send, receive, or close can wake this select call
    status = register_select_waiter(channel_list, channel_count, &waiter, nodes);
    if(status != SUCCESS){
        unregister_select_waiter(nodes, channel_count);
        free(nodes);
        pthread_cond_destroy(&waiter.cond);
        pthread_mutex_destroy(&waiter.lock);
        return status;
    }
    pthread_mutex_lock(&waiter.lock);
    // Loop until a channel becomes ready or an error/close is detected
    for(;;){
        // Unlock waiter before trying select
        pthread_mutex_unlock(&waiter.lock);
        status = try_select_once(channel_list, channel_count, selected_index);
        pthread_mutex_lock(&waiter.lock);
        if(status != CHANNEL_EMPTY){
            break;
        }
        // Wait until a channel operation or close signals this select waiter
        while (!waiter.signaled){
            pthread_cond_wait(&waiter.cond, &waiter.lock);
        }
        waiter.signaled = false;
    }
    pthread_mutex_unlock(&waiter.lock);
    unregister_select_waiter(nodes, channel_count);
    free(nodes);
    pthread_cond_destroy(&waiter.cond);
    pthread_mutex_destroy(&waiter.lock);
    return status;
}