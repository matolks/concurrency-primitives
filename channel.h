#ifndef CHANNEL_H
#define CHANNEL_H

#include <stdio.h>
#include <stdlib.h>
#include <pthread.h> 
#include <semaphore.h> 
#include "buffer.h"
#include <stddef.h>
#include <string.h>
#include <stdbool.h>

struct select_waiter_node;

// Return values for channel functions
enum channel_status {
    CHANNEL_EMPTY = 0,  
    CHANNEL_FULL = 0,   
    SUCCESS = 1,        
    GENERIC_ERROR = -1, 
    GEN_ERROR = -1,    
    CLOSED_ERROR = -2,  
    DESTROY_ERROR = -3 
};

// Channel object
typedef struct {
    buffer_t* buffer;
    pthread_mutex_t lock; 
    pthread_cond_t send; 
    pthread_cond_t receive; 
    bool closed; 
    struct select_waiter_node* select_waiters;
    size_t select_waiter_count;
} channel_t;

// Direction for channel_select operations
enum direction {
    SEND,
    RECV,
};

// Entry used by channel_select
typedef struct {
    channel_t* channel;
    enum direction dir;
    void* data;
} select_t;

// Creates a channel with the given buffer size
channel_t* channel_create(size_t size);

// Sends data to a channel, blocking if the buffer is full
enum channel_status channel_send(channel_t* channel, void* data);

// Receives data from a channel, blocking if the buffer is empty
enum channel_status channel_receive(channel_t* channel, void** data);

// Sends data to a channel without blocking
enum channel_status channel_non_blocking_send(channel_t* channel, void* data);

// Receives data from a channel without blocking
enum channel_status channel_non_blocking_receive(channel_t* channel, void** data);

// Closes a channel and wakes blocked operations
enum channel_status channel_close(channel_t* channel);

// Destroys a closed channel
enum channel_status channel_destroy(channel_t* channel);

// Selects the first channel that can complete its requested operation
enum channel_status channel_select(select_t* channel_list, size_t channel_count, size_t* selected_index);

#endif // CHANNEL_H
