#ifndef MB_DEDUP_H
#define MB_DEDUP_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define MB_DEDUP_TTL_SEC      3600U
#define MB_MSG_FRESH_SEC      300U
#define MB_MSG_FUTURE_MAX_SEC 60U
#define MB_DEDUP_STREAM_MAX   64

typedef struct mb_dedup_table mb_dedup_table_t;

mb_dedup_table_t *mb_dedup_create(size_t initial_cap_pow2);
void              mb_dedup_destroy(mb_dedup_table_t *t);

bool   mb_dedup_upsert(mb_dedup_table_t *t, const char *stream_name,
                       const uint8_t uuid[16],
                       uint64_t now_sec, uint64_t candidate_new_seq,
                       uint64_t *out_orig_seq);
bool   mb_dedup_remove(mb_dedup_table_t *t, const char *stream_name,
                       const uint8_t uuid[16]);
bool   mb_dedup_set_seq(mb_dedup_table_t *t, const char *stream_name,
                        const uint8_t uuid[16], uint64_t orig_seq);
size_t mb_dedup_purge_expired(mb_dedup_table_t *t, uint64_t now_sec);
size_t mb_dedup_active_count(const mb_dedup_table_t *t);

#endif /* MB_DEDUP_H */
