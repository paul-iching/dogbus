#ifndef MB_MANAGER_H
#define MB_MANAGER_H

#include "mb_atomic.h"
#include "mb_cold.h"
#include "mb_dedup.h"
#include "mb_wal.h"
#include "mb_worker.h"
#include <stdbool.h>
#include <stdint.h>

typedef enum {
    BP_LEVEL_NORMAL = 0,
    BP_LEVEL_YELLOW = 1,
    BP_LEVEL_RED    = 2
} mb_backpressure_t;

typedef enum {
    SESSION_ROLE_PRODUCER = 1,
    SESSION_ROLE_CONSUMER = 2
} mb_session_role_t;

typedef struct {
    size_t   mem_limit_bytes;
    uint64_t disk_min_free_bytes;
    uint32_t session_timeout_ms;
    uint32_t wal_flush_interval_ms;
    uint64_t cold_read_rate_bps;
} mb_manager_cfg_t;

typedef void (*mb_on_stats_tick_fn)(mb_stream_t *stream, void *ctx);
typedef struct mb_server_manager mb_server_manager_t;

mb_server_manager_t *mb_manager_create(const mb_manager_cfg_t *cfg,
                                       mb_wal_t *wal,
                                       mb_dedup_table_t *dedup,
                                       mb_rate_limiter_t *cold_limiter);
void                 mb_manager_destroy(mb_server_manager_t *mgr);

int  mb_manager_register_stream(mb_server_manager_t *mgr, mb_stream_t *s,
                                mb_cold_store_t *cs, uint64_t max_cold_bytes);
void mb_manager_unregister_stream(mb_server_manager_t *mgr, mb_stream_t *s);
void mb_manager_set_stats_callback(mb_server_manager_t *mgr, mb_on_stats_tick_fn cb, void *ctx);

int  mb_manager_start(mb_server_manager_t *mgr);
void mb_manager_stop(mb_server_manager_t *mgr);

void mb_manager_session_add(mb_server_manager_t *mgr, uint64_t conn_id,
                            mb_session_role_t role, mb_worker_t *owner_worker);
void mb_manager_session_touch(mb_server_manager_t *mgr, uint64_t conn_id);
void mb_manager_session_remove(mb_server_manager_t *mgr, uint64_t conn_id);

void mb_manager_inc_pub(mb_server_manager_t *mgr, bool is_overwrite);
void mb_manager_inc_push(mb_server_manager_t *mgr);
void mb_manager_inc_pull(mb_server_manager_t *mgr);
void mb_manager_inc_err(mb_server_manager_t *mgr, mb_status_t err_code);

bool              mb_manager_allow_write(const mb_server_manager_t *mgr);
mb_backpressure_t mb_manager_bp_level(const mb_server_manager_t *mgr);

size_t mb_manager_encode_metrics(mb_server_manager_t *mgr, uint8_t scope_mask,
                                 const char *target_stream,
                                 uint8_t *out_buf, size_t out_cap);

#endif /* MB_MANAGER_H */
