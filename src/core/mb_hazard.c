#include "mb_hazard.h"
#include "cmn_base.h"

#define MB_HP_RETIRE_BATCH 64

typedef struct mb_retire_node {
    void *ptr;
    struct mb_retire_node *next;
} mb_retire_node_t;

struct mb_hp_record {
    MB_CACHE_ALIGNED atomic_bool active;
    _Atomic(void *) slots[MB_HP_SLOTS_PER_THREAD];
    mb_retire_node_t *retire_list;
    size_t retire_count;
};

struct mb_hp_domain {
    mb_hp_record_t records[MB_HP_MAX_THREADS];
    mb_reclaim_fn  reclaim_cb;
    void          *cb_ctx;
};

mb_hp_domain_t *mb_hp_domain_create(mb_reclaim_fn reclaim_cb, void *cb_ctx) {
    if (!reclaim_cb) return NULL;
    mb_hp_domain_t *dom = aligned_alloc(MB_CACHE_LINE_SIZE,
                                        MB_ALIGN_UP(sizeof(mb_hp_domain_t), MB_CACHE_LINE_SIZE));
    if (!dom) return NULL;
    memset(dom, 0, sizeof(mb_hp_domain_t));
    dom->reclaim_cb = reclaim_cb;
    dom->cb_ctx = cb_ctx;
    for (size_t i = 0; i < MB_HP_MAX_THREADS; i++) {
        atomic_init(&dom->records[i].active, false);
        for (size_t j = 0; j < MB_HP_SLOTS_PER_THREAD; j++) {
            atomic_init(&dom->records[i].slots[j], NULL);
        }
    }
    return dom;
}

void mb_hp_domain_destroy(mb_hp_domain_t *dom) {
    if (!dom) return;
    for (size_t i = 0; i < MB_HP_MAX_THREADS; i++) {
        mb_retire_node_t *cur = dom->records[i].retire_list;
        while (cur) {
            mb_retire_node_t *nxt = cur->next;
            dom->reclaim_cb(cur->ptr, dom->cb_ctx);
            cmn_free(cur);
            cur = nxt;
        }
    }
    cmn_free(dom);
}

mb_hp_record_t *mb_hp_register_thread(mb_hp_domain_t *dom) {
    if (!dom) return NULL;
    for (size_t i = 0; i < MB_HP_MAX_THREADS; i++) {
        bool expected = false;
        if (atomic_compare_exchange_strong_explicit(
                &dom->records[i].active, &expected, true,
                memory_order_acq_rel, memory_order_relaxed)) {
            return &dom->records[i];
        }
    }
    return NULL;
}

void mb_hp_unregister_thread(mb_hp_record_t *rec) {
    if (!rec) return;
    mb_hp_clear_all(rec);
    atomic_store_explicit(&rec->active, false, memory_order_release);
}

void *mb_hp_protect(mb_hp_record_t *rec, size_t slot_idx, _Atomic(void *) *src) {
    if (!rec || slot_idx >= MB_HP_SLOTS_PER_THREAD || !src) return NULL;
    void *ptr = atomic_load_explicit(src, memory_order_acquire);
    for (;;) {
        atomic_store_explicit(&rec->slots[slot_idx], ptr, memory_order_seq_cst);
        void *recheck = atomic_load_explicit(src, memory_order_acquire);
        if (mb_likely(recheck == ptr)) return ptr;
        ptr = recheck;
    }
}

void mb_hp_clear(mb_hp_record_t *rec, size_t slot_idx) {
    if (rec && slot_idx < MB_HP_SLOTS_PER_THREAD) {
        atomic_store_explicit(&rec->slots[slot_idx], NULL, memory_order_release);
    }
}

void mb_hp_clear_all(mb_hp_record_t *rec) {
    if (!rec) return;
    for (size_t j = 0; j < MB_HP_SLOTS_PER_THREAD; j++) {
        atomic_store_explicit(&rec->slots[j], NULL, memory_order_release);
    }
}

static bool is_ptr_protected(mb_hp_domain_t *dom, void *ptr) {
    for (size_t i = 0; i < MB_HP_MAX_THREADS; i++) {
        if (!atomic_load_explicit(&dom->records[i].active, memory_order_acquire)) continue;
        for (size_t j = 0; j < MB_HP_SLOTS_PER_THREAD; j++) {
            if (atomic_load_explicit(&dom->records[i].slots[j], memory_order_acquire) == ptr) {
                return true;
            }
        }
    }
    return false;
}

void mb_hp_retire(mb_hp_domain_t *dom, mb_hp_record_t *rec, void *ptr) {
    if (!dom || !rec || !ptr) return;
    mb_retire_node_t *node = cmn_alloc(sizeof(mb_retire_node_t));
    if (!node) {
        while (is_ptr_protected(dom, ptr)) mb_cpu_relax();
        dom->reclaim_cb(ptr, dom->cb_ctx);
        return;
    }
    node->ptr = ptr;
    node->next = rec->retire_list;
    rec->retire_list = node;
    rec->retire_count++;
    if (rec->retire_count >= MB_HP_RETIRE_BATCH) mb_hp_scan(dom, rec);
}

size_t mb_hp_scan(mb_hp_domain_t *dom, mb_hp_record_t *rec) {
    if (!dom || !rec) return 0;
    atomic_thread_fence(memory_order_seq_cst);
    size_t freed = 0;
    mb_retire_node_t **pp = &rec->retire_list;
    while (*pp) {
        mb_retire_node_t *cur = *pp;
        if (!is_ptr_protected(dom, cur->ptr)) {
            *pp = cur->next;
            dom->reclaim_cb(cur->ptr, dom->cb_ctx);
            cmn_free(cur);
            rec->retire_count--;
            freed++;
        } else {
            pp = &cur->next;
        }
    }
    return freed;
}
