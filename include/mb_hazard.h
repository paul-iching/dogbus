#ifndef MB_HAZARD_H
#define MB_HAZARD_H

#include "mb_atomic.h"

#define MB_HP_MAX_THREADS 128
#define MB_HP_SLOTS_PER_THREAD 4

typedef void (*mb_reclaim_fn)(void *ptr, void *ctx);

typedef struct mb_hp_domain mb_hp_domain_t;
typedef struct mb_hp_record mb_hp_record_t;

mb_hp_domain_t *mb_hp_domain_create(mb_reclaim_fn reclaim_cb, void *cb_ctx);
void            mb_hp_domain_destroy(mb_hp_domain_t *dom);

mb_hp_record_t *mb_hp_register_thread(mb_hp_domain_t *dom);
void            mb_hp_unregister_thread(mb_hp_record_t *rec);

void  *mb_hp_protect(mb_hp_record_t *rec, size_t slot_idx, _Atomic(void *) *src);
void   mb_hp_clear(mb_hp_record_t *rec, size_t slot_idx);
void   mb_hp_clear_all(mb_hp_record_t *rec);

void   mb_hp_retire(mb_hp_domain_t *dom, mb_hp_record_t *rec, void *ptr);
size_t mb_hp_scan(mb_hp_domain_t *dom, mb_hp_record_t *rec);

#endif /* MB_HAZARD_H */
