#include "mb_ringbuf.h"
#include "cmn_base.h"

static inline bool is_power_of_two(size_t n) {
    return n >= 2 && (n & (n - 1)) == 0;
}

int mb_mpsc_init(mb_mpsc_queue_t *q, size_t capacity_pow2) {
    if (!q || !is_power_of_two(capacity_pow2)) return -1;
    q->slots = aligned_alloc(MB_CACHE_LINE_SIZE,
                             MB_ALIGN_UP(sizeof(mb_mpsc_slot_t) * capacity_pow2, MB_CACHE_LINE_SIZE));
    if (!q->slots) return -1;
    for (size_t i = 0; i < capacity_pow2; i++) {
        atomic_init(&q->slots[i].seq, i);
        q->slots[i].ptr = NULL;
    }
    q->mask = capacity_pow2 - 1;
    atomic_init(&q->enqueue_pos, 0);
    atomic_init(&q->dequeue_pos, 0);
    return 0;
}

void mb_mpsc_destroy(mb_mpsc_queue_t *q) {
    if (q && q->slots) {
        cmn_free(q->slots);
    }
}

bool mb_mpsc_push(mb_mpsc_queue_t *q, void *ptr) {
    mb_mpsc_slot_t *slot;
    size_t pos = atomic_load_explicit(&q->enqueue_pos, memory_order_relaxed);
    for (;;) {
        slot = &q->slots[pos & q->mask];
        size_t seq = atomic_load_explicit(&slot->seq, memory_order_acquire);
        intptr_t diff = (intptr_t)seq - (intptr_t)pos;
        if (diff == 0) {
            if (atomic_compare_exchange_weak_explicit(
                    &q->enqueue_pos, &pos, pos + 1,
                    memory_order_relaxed, memory_order_relaxed)) {
                break;
            }
        } else if (diff < 0) {
            return false;
        } else {
            pos = atomic_load_explicit(&q->enqueue_pos, memory_order_relaxed);
        }
    }
    slot->ptr = ptr;
    atomic_store_explicit(&slot->seq, pos + 1, memory_order_release);
    return true;
}

bool mb_mpsc_pop(mb_mpsc_queue_t *q, void **out_ptr) {
    size_t pos = atomic_load_explicit(&q->dequeue_pos, memory_order_relaxed);
    mb_mpsc_slot_t *slot = &q->slots[pos & q->mask];
    size_t seq = atomic_load_explicit(&slot->seq, memory_order_acquire);
    intptr_t diff = (intptr_t)seq - (intptr_t)(pos + 1);
    if (diff < 0) return false;
    *out_ptr = slot->ptr;
    slot->ptr = NULL;
    atomic_store_explicit(&q->dequeue_pos, pos + 1, memory_order_relaxed);
    atomic_store_explicit(&slot->seq, pos + q->mask + 1, memory_order_release);
    return true;
}

size_t mb_mpsc_approx_size(const mb_mpsc_queue_t *q) {
    size_t enq = atomic_load_explicit(&q->enqueue_pos, memory_order_relaxed);
    size_t deq = atomic_load_explicit(&q->dequeue_pos, memory_order_relaxed);
    return (enq >= deq) ? (enq - deq) : 0;
}
