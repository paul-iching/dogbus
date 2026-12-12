#ifndef MB_RINGBUF_H
#define MB_RINGBUF_H

#include "mb_atomic.h"

typedef struct mb_mpsc_slot {
    atomic_size_t seq;
    void         *ptr;
} mb_mpsc_slot_t;

typedef struct mb_mpsc_queue {
    mb_mpsc_slot_t *slots;
    size_t          mask;
    MB_CACHE_ALIGNED atomic_size_t enqueue_pos;
    MB_CACHE_ALIGNED atomic_size_t dequeue_pos;
} mb_mpsc_queue_t;

int    mb_mpsc_init(mb_mpsc_queue_t *q, size_t capacity_pow2);
void   mb_mpsc_destroy(mb_mpsc_queue_t *q);
bool   mb_mpsc_push(mb_mpsc_queue_t *q, void *ptr);
bool   mb_mpsc_pop(mb_mpsc_queue_t *q, void **out_ptr);
size_t mb_mpsc_approx_size(const mb_mpsc_queue_t *q);

#endif /* MB_RINGBUF_H */
