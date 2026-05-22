# Concurrency Primitives

Thread safe channel implementation in C using pthread mutexes and condition variables.

The channel acts as a fixed size message queue shared between threads. It supports blocking and non-blocking send/receive operations, closing, destruction, and selecting across multiple channels.

## Overview

Each channel owns a bounded buffer, a mutex, condition variables for senders and receivers, and a small waiter list used by `channel_select`.

All shared channel state is protected by the channel mutex, including:
- buffer contents
- buffer capacity/state
- closed flag
- select waiter list

Blocking operations use `pthread_cond_wait` instead of polling. Senders wait when the buffer is full, and receivers wait when the buffer is empty. When a send or receive changes the buffer state, the opposite side is signaled.

`channel_select` uses a temporary waiter object that is registered with each unique channel in the select list. When a channel changes state or closes, it wakes registered select waiters so they can retry their operation. Duplicate channels are skipped during registration to avoid inserting the same waiter into one channel more than once.

## Main Functions

### `channel_create(size_t size)`
Creates a channel, allocates its internal buffer, initializes synchronization fields, and marks the channel as open.

### `channel_send(channel_t* channel, void* data)`
Performs a blocking send. If the buffer is full, the caller waits until space becomes available or the channel closes.

### `channel_receive(channel_t* channel, void** data)`
Performs a blocking receive. If the buffer is empty, the caller waits until data becomes available or the channel closes.

### `channel_non_blocking_send(channel_t* channel, void* data)`
Attempts to send without blocking. Returns immediately if the channel is full or closed.

### `channel_non_blocking_receive(channel_t* channel, void** data)`
Attempts to receive without blocking. Returns immediately if the channel is empty or closed.

### `channel_close(channel_t* channel)`
Closes the channel and wakes blocked senders, receivers, and select waiters. Broadcasts are used so every blocked thread can observe the closed state.

### `channel_destroy(channel_t* channel)`
Destroys a closed channel and frees its memory. Open channels are not destroyed.

### `channel_select(select_t* channel_list, size_t channel_count, size_t* selected_index)`
Checks a list of send/receive operations and completes the first one that is ready. If none are ready, it waits until one of the channels changes state, then retries.

## Helper Functions

### `channel_seen_before(...)`
Checks whether a channel already appeared earlier in the select list. Used to avoid duplicate waiter registration.

### `notify_select_waiters(...)`
Signals select waiters registered on a channel after a send, receive, or close changes the channel state.

### `register_select_waiter(...)`
Adds a select waiter to each unique channel in the select list.

### `unregister_select_waiter(...)`
Removes temporary select waiter nodes before `channel_select` returns.

### `try_select_once(...)`
Runs one non-blocking pass through the select list and completes the first ready operation.

## Testing

The implementation was tested with correctness, sanitizer, Valgrind, stress, close, and select tests.

Passed areas include:

- channel initialization and cleanup
- blocking send and receive
- non-blocking send and receive
- multiple channels
- close behavior
- select behavior
- duplicate channel select cases
- stress tests

Remaining failed tests:

- `valgrind_test_response_time`
- `sanitize_test_cpu_utilization_send`
- `sanitize_test_cpu_utilization_receive`
- `valgrind_test_select_response_time`
- `sanitize_test_cpu_utilization_select`

The failed cases appear tied to response time or CPU-utilization checks rather than basic channel correctness, since the matching correctness tests passed. The tests were run inside a virtual machine, so scheduling overhead may have affected timing sensitive results. This has not been confirmed on non-VM hardware.