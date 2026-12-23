#ifndef MB_COLD_H
#define MB_COLD_H

#include "mb_stream.h"
#include <stdbool.h>
#include <stdint.h>

typedef struct __attribute__((packed)) {
    uint64_t start_seq;
    uint64_t end_seq;
    uint64_t file_offset;
    uint32_t byte_len;
    uint32_t msg_count;
} mb_cold_idx_entry_t;

typedef struct {
    pthread_spinlock_t lock;
    uint64_t           rate_bytes_per_sec;
    uint64_t           burst_bytes;
    double             tokens;
    uint64_t           last_refill_ms;
} mb_rate_limiter_t;

typedef struct mb_cold_store mb_cold_store_t;

void mb_limiter_init(mb_rate_limiter_t *rl, uint64_t rate_bytes_per_sec, uint64_t burst_bytes);
void mb_limiter_set_rate(mb_rate_limiter_t *rl, uint64_t rate_bytes_per_sec);
bool mb_limiter_try_consume(mb_rate_limiter_t *rl, size_t bytes, uint32_t *out_retry_after_ms);

mb_cold_store_t *mb_cold_open(const char *dir_path, const char *stream_name);
void             mb_cold_close(mb_cold_store_t *cs);

size_t   mb_cold_reconcile_stream(mb_cold_store_t *cs, mb_stream_t *s, uint64_t server_now_sec);
uint64_t mb_cold_enforce_retention(mb_cold_store_t *cs, mb_stream_t *s, uint64_t max_cold_bytes);
int      mb_cold_overwrite(mb_cold_store_t *cs, uint64_t seq,
                           const uint8_t msg_uuid[16], uint64_t msg_tm_create,
                           const void *payload, uint32_t payload_len);
int      mb_cold_read_seq(mb_cold_store_t *cs, uint64_t seq,
                          mb_msg_record_t *out_hdr, void *payload_buf, size_t buf_cap);
uint64_t mb_cold_max_seq(const mb_cold_store_t *cs);
int      mb_cold_sync(mb_cold_store_t *cs);
int      mb_cold_delete_files(const char *dir_path, const char *stream_name);

void mb_cold_hot_pull_range(mb_cold_store_t *cs, mb_stream_t *s,
                            mb_rate_limiter_t *limiter,
                            uint64_t begin_seq, uint64_t end_seq,
                            size_t max_fetch_bytes, uint32_t max_fetch_msgs,
                            uint8_t *out_buf, size_t out_buf_cap,
                            mb_pull_result_t *out_res,
                            uint32_t *out_retry_after_ms);

uint64_t mb_cold_disk_bytes(const mb_cold_store_t *cs);
uint32_t mb_cold_block_count(const mb_cold_store_t *cs);

#endif /* MB_COLD_H */
