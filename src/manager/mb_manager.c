#include "mb_manager.h"
#include "cmn_base.h"
#include <sys/statvfs.h>

#define MAX_MANAGED_STREAMS 256
#define SESSION_BUCKETS     1024

typedef struct {
    char     name[64];
    uint64_t cold_max;
} mb_cold_bound_t;

typedef struct {
    mb_cold_bound_t *bounds;
    size_t           nbound;
} mb_wal_keep_ctx_t;

static bool wal_keep_uncheckpointed(const char *stream_name, uint8_t stream_len,
                                    uint8_t rec_type, uint64_t seq, void *ctx) {
    (void)rec_type;
    mb_wal_keep_ctx_t *k = (mb_wal_keep_ctx_t *)ctx;
    for (size_t i = 0; i < k->nbound; i++) {
        if (cmn_strlen(k->bounds[i].name) == stream_len &&
            cmn_memcmp(k->bounds[i].name, stream_name, stream_len) == 0) {
            return seq > k->bounds[i].cold_max;
        }
    }
    return true;
}

typedef struct mb_session {
    uint64_t          conn_id;
    mb_session_role_t role;
    mb_worker_t      *owner_worker;
    atomic_uint_fast64_t last_active_ms;
    struct mb_session *next;
} mb_session_t;

typedef struct {
    mb_stream_t     *stream;
    mb_cold_store_t *cold;
    uint64_t         max_cold_bytes;
} managed_stream_t;

struct mb_server_manager {
    mb_manager_cfg_t   cfg;
    mb_wal_t          *wal;
    mb_dedup_table_t  *dedup;
    mb_rate_limiter_t *cold_limiter;

    pthread_t          tid;
    atomic_bool        running;
    uint64_t           start_sec;

    pthread_mutex_t     stream_lock;
    managed_stream_t    streams[MAX_MANAGED_STREAMS];
    size_t              stream_count;
    mb_on_stats_tick_fn stats_cb;
    void               *stats_ctx;

    pthread_mutex_t    sess_lock;
    mb_session_t      *sess_buckets[SESSION_BUCKETS];
    atomic_uint        active_producers;
    atomic_uint        active_consumers;
    atomic_uint_fast64_t timeout_kicked_total;

    MB_CACHE_ALIGNED atomic_uint_fast64_t total_pub;
    MB_CACHE_ALIGNED atomic_uint_fast64_t total_overwrite;
    MB_CACHE_ALIGNED atomic_uint_fast64_t total_push;
    MB_CACHE_ALIGNED atomic_uint_fast64_t total_pull;
    MB_CACHE_ALIGNED atomic_uint_fast64_t err_expired_cnt;
    MB_CACHE_ALIGNED atomic_uint_fast64_t err_gap_cnt;
    MB_CACHE_ALIGNED atomic_uint_fast64_t err_ratelimit_cnt;

    atomic_int           bp_level;
    atomic_uint_fast64_t rss_bytes;
    atomic_uint_fast64_t disk_free_bytes;
};

static uint64_t now_mono_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)ts.tv_nsec / 1000000ULL;
}

static uint64_t now_unix_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (uint64_t)ts.tv_sec;
}

static uint64_t read_process_rss_bytes(void) {
    FILE *fp = fopen("/proc/self/statm", "r");
    if (!fp) return 0;
    unsigned long size_pages = 0, rss_pages = 0;
    if (fscanf(fp, "%lu %lu", &size_pages, &rss_pages) != 2) {
        fclose(fp);
        return 0;
    }
    fclose(fp);
    return (uint64_t)rss_pages * (uint64_t)sysconf(_SC_PAGESIZE);
}

static uint64_t read_disk_free_bytes(const char *path) {
    struct statvfs st;
    if (statvfs(path, &st) != 0) return UINT64_MAX;
    return (uint64_t)st.f_bavail * (uint64_t)st.f_frsize;
}

mb_server_manager_t *mb_manager_create(const mb_manager_cfg_t *cfg,
                                       mb_wal_t *wal,
                                       mb_dedup_table_t *dedup,
                                       mb_rate_limiter_t *cold_limiter) {
    mb_server_manager_t *mgr = cmn_calloc(1, sizeof(mb_server_manager_t));
    if (!mgr) return NULL;
    mgr->cfg          = *cfg;
    mgr->wal          = wal;
    mgr->dedup        = dedup;
    mgr->cold_limiter = cold_limiter;
    mgr->start_sec    = now_unix_sec();
    pthread_mutex_init(&mgr->stream_lock, NULL);
    pthread_mutex_init(&mgr->sess_lock, NULL);
    atomic_init(&mgr->bp_level, BP_LEVEL_NORMAL);
    return mgr;
}

void mb_manager_destroy(mb_server_manager_t *mgr) {
    if (!mgr) return;
    for (int i = 0; i < SESSION_BUCKETS; i++) {
        mb_session_t *s = mgr->sess_buckets[i];
        while (s) {
            mb_session_t *nxt = s->next;
            cmn_free(s);
            s = nxt;
        }
    }
    pthread_mutex_destroy(&mgr->stream_lock);
    pthread_mutex_destroy(&mgr->sess_lock);
    cmn_free(mgr);
}

int mb_manager_register_stream(mb_server_manager_t *mgr, mb_stream_t *s,
                               mb_cold_store_t *cs, uint64_t max_cold_bytes) {
    pthread_mutex_lock(&mgr->stream_lock);
    if (mgr->stream_count >= MAX_MANAGED_STREAMS) {
        pthread_mutex_unlock(&mgr->stream_lock);
        return -1;
    }
    mgr->streams[mgr->stream_count].stream         = s;
    mgr->streams[mgr->stream_count].cold           = cs;
    mgr->streams[mgr->stream_count].max_cold_bytes = max_cold_bytes;
    mgr->stream_count++;
    pthread_mutex_unlock(&mgr->stream_lock);
    return 0;
}

void mb_manager_unregister_stream(mb_server_manager_t *mgr, mb_stream_t *s) {
    if (!mgr || !s) return;
    pthread_mutex_lock(&mgr->stream_lock);
    for (size_t i = 0; i < mgr->stream_count; i++) {
        if (mgr->streams[i].stream == s) {
            mgr->streams[i] = mgr->streams[mgr->stream_count - 1];
            mgr->stream_count--;
            break;
        }
    }
    pthread_mutex_unlock(&mgr->stream_lock);
}

void mb_manager_set_stats_callback(mb_server_manager_t *mgr, mb_on_stats_tick_fn cb, void *ctx) {
    pthread_mutex_lock(&mgr->stream_lock);
    mgr->stats_cb  = cb;
    mgr->stats_ctx = ctx;
    pthread_mutex_unlock(&mgr->stream_lock);
}

void mb_manager_session_add(mb_server_manager_t *mgr, uint64_t conn_id,
                            mb_session_role_t role, mb_worker_t *owner_worker) {
    mb_session_t *s = cmn_calloc(1, sizeof(mb_session_t));
    s->conn_id = conn_id;
    s->role = role;
    s->owner_worker = owner_worker;
    atomic_init(&s->last_active_ms, now_mono_ms());

    pthread_mutex_lock(&mgr->sess_lock);
    size_t b = conn_id & (SESSION_BUCKETS - 1);
    s->next = mgr->sess_buckets[b];
    mgr->sess_buckets[b] = s;
    pthread_mutex_unlock(&mgr->sess_lock);

    if (role == SESSION_ROLE_PRODUCER) {
        atomic_fetch_add_explicit(&mgr->active_producers, 1, memory_order_relaxed);
    } else {
        atomic_fetch_add_explicit(&mgr->active_consumers, 1, memory_order_relaxed);
    }
}

void mb_manager_session_touch(mb_server_manager_t *mgr, uint64_t conn_id) {
    pthread_mutex_lock(&mgr->sess_lock);
    mb_session_t *s = mgr->sess_buckets[conn_id & (SESSION_BUCKETS - 1)];
    while (s) {
        if (s->conn_id == conn_id) {
            atomic_store_explicit(&s->last_active_ms, now_mono_ms(), memory_order_relaxed);
            break;
        }
        s = s->next;
    }
    pthread_mutex_unlock(&mgr->sess_lock);
}

void mb_manager_session_remove(mb_server_manager_t *mgr, uint64_t conn_id) {
    pthread_mutex_lock(&mgr->sess_lock);
    size_t b = conn_id & (SESSION_BUCKETS - 1);
    mb_session_t **pp = &mgr->sess_buckets[b];
    while (*pp) {
        if ((*pp)->conn_id == conn_id) {
            mb_session_t *del = *pp;
            *pp = del->next;
            if (del->role == SESSION_ROLE_PRODUCER) {
                atomic_fetch_sub_explicit(&mgr->active_producers, 1, memory_order_relaxed);
            } else {
                atomic_fetch_sub_explicit(&mgr->active_consumers, 1, memory_order_relaxed);
            }
            cmn_free(del);
            break;
        }
        pp = &(*pp)->next;
    }
    pthread_mutex_unlock(&mgr->sess_lock);
}

static void sweep_expired_sessions(mb_server_manager_t *mgr, uint64_t now_ms) {
    uint64_t timeout = mgr->cfg.session_timeout_ms ? mgr->cfg.session_timeout_ms : 15000ULL;

    pthread_mutex_lock(&mgr->sess_lock);
    for (int i = 0; i < SESSION_BUCKETS; i++) {
        mb_session_t **pp = &mgr->sess_buckets[i];
        while (*pp) {
            mb_session_t *cur = *pp;
            uint64_t last = atomic_load_explicit(&cur->last_active_ms, memory_order_relaxed);
            if (now_ms > last && (now_ms - last) >= timeout) {
                *pp = cur->next;
                if (cur->role == SESSION_ROLE_PRODUCER) {
                    atomic_fetch_sub_explicit(&mgr->active_producers, 1, memory_order_relaxed);
                } else {
                    atomic_fetch_sub_explicit(&mgr->active_consumers, 1, memory_order_relaxed);
                }
                atomic_fetch_add_explicit(&mgr->timeout_kicked_total, 1, memory_order_relaxed);
                if (cur->owner_worker) {
                    mb_worker_close_conn(cur->owner_worker, cur->conn_id);
                }
                cmn_free(cur);
            } else {
                pp = &cur->next;
            }
        }
    }
    pthread_mutex_unlock(&mgr->sess_lock);
}

static void evaluate_resource_backpressure(mb_server_manager_t *mgr) {
    uint64_t rss = read_process_rss_bytes();
    uint64_t free_disk = read_disk_free_bytes(".");
    atomic_store_explicit(&mgr->rss_bytes, rss, memory_order_relaxed);
    atomic_store_explicit(&mgr->disk_free_bytes, free_disk, memory_order_relaxed);

    mb_backpressure_t next_bp = BP_LEVEL_NORMAL;
    if (mgr->cfg.mem_limit_bytes > 0) {
        double ratio = (double)rss / (double)mgr->cfg.mem_limit_bytes;
        if (ratio >= 0.85) next_bp = BP_LEVEL_RED;
        else if (ratio >= 0.75) next_bp = BP_LEVEL_YELLOW;
    }
    if (mgr->cfg.disk_min_free_bytes > 0 && free_disk < mgr->cfg.disk_min_free_bytes) {
        next_bp = BP_LEVEL_RED;
    }

    int prev = atomic_exchange_explicit(&mgr->bp_level, next_bp, memory_order_release);
    if (prev != (int)next_bp && mgr->cold_limiter && mgr->cfg.cold_read_rate_bps > 0) {
        uint64_t target_rate = (next_bp == BP_LEVEL_NORMAL)
                               ? mgr->cfg.cold_read_rate_bps
                               : (mgr->cfg.cold_read_rate_bps / 4);
        mb_limiter_set_rate(mgr->cold_limiter, target_rate);
    }
}

static void *manager_loop(void *arg) {
    mb_server_manager_t *mgr = (mb_server_manager_t *)arg;
    uint32_t tick_count = 0;

    while (atomic_load_explicit(&mgr->running, memory_order_acquire)) {
        usleep(100 * 1000);
        tick_count++;
        uint64_t now_ms = now_mono_ms();
        uint64_t now_sec = now_unix_sec();

        if (mgr->wal && mb_wal_pending_bytes(mgr->wal) > 0) {
            if (mb_wal_flush(mgr->wal) != 0) {
                atomic_store_explicit(&mgr->bp_level, BP_LEVEL_RED, memory_order_release);
            }
        }

        if (tick_count % 10 == 0) {
            sweep_expired_sessions(mgr, now_ms);
            evaluate_resource_backpressure(mgr);

            pthread_mutex_lock(&mgr->stream_lock);
            for (size_t i = 0; i < mgr->stream_count; i++) {
                mb_stream_t *st = mgr->streams[i].stream;
                mb_cold_store_t *cs = mgr->streams[i].cold;
                uint64_t cap = mgr->streams[i].max_cold_bytes;

                if (cs && st) {
                    mb_cold_reconcile_stream(cs, st, now_sec);
                    if (cap > 0) mb_cold_enforce_retention(cs, st, cap);
                    mb_cold_sync(cs);
                }
                if (st && mgr->stats_cb) mgr->stats_cb(st, mgr->stats_ctx);
            }
            pthread_mutex_unlock(&mgr->stream_lock);

            if (mgr->wal) {
                mb_cold_bound_t bounds[MAX_MANAGED_STREAMS];
                size_t nbound = 0;
                pthread_mutex_lock(&mgr->stream_lock);
                for (size_t i = 0; i < mgr->stream_count && nbound < MAX_MANAGED_STREAMS; i++) {
                    if (!mgr->streams[i].stream) continue;
                    cmn_snprintf(bounds[nbound].name, sizeof(bounds[nbound].name), "%s",
                                 mgr->streams[i].stream->name);
                    bounds[nbound].cold_max = mb_cold_max_seq(mgr->streams[i].cold);
                    nbound++;
                }
                pthread_mutex_unlock(&mgr->stream_lock);
                mb_wal_keep_ctx_t kctx = { .bounds = bounds, .nbound = nbound };
                mb_wal_checkpoint(mgr->wal, wal_keep_uncheckpointed, &kctx);
            }
        }

        if (tick_count % 100 == 0 && mgr->dedup) {
            mb_dedup_purge_expired(mgr->dedup, now_sec);
        }
    }
    return NULL;
}

int mb_manager_start(mb_server_manager_t *mgr) {
    atomic_store_explicit(&mgr->running, true, memory_order_release);
    return pthread_create(&mgr->tid, NULL, manager_loop, mgr);
}

void mb_manager_stop(mb_server_manager_t *mgr) {
    atomic_store_explicit(&mgr->running, false, memory_order_release);
    pthread_join(mgr->tid, NULL);
}

void mb_manager_inc_pub(mb_server_manager_t *mgr, bool is_overwrite) {
    atomic_fetch_add_explicit(&mgr->total_pub, 1, memory_order_relaxed);
    if (is_overwrite) atomic_fetch_add_explicit(&mgr->total_overwrite, 1, memory_order_relaxed);
}

void mb_manager_inc_push(mb_server_manager_t *mgr) {
    atomic_fetch_add_explicit(&mgr->total_push, 1, memory_order_relaxed);
}

void mb_manager_inc_pull(mb_server_manager_t *mgr) {
    atomic_fetch_add_explicit(&mgr->total_pull, 1, memory_order_relaxed);
}

void mb_manager_inc_err(mb_server_manager_t *mgr, mb_status_t err_code) {
    if (err_code == ERR_MSG_EXPIRED) atomic_fetch_add_explicit(&mgr->err_expired_cnt, 1, memory_order_relaxed);
    else if (err_code == ERR_SEQ_GAP) atomic_fetch_add_explicit(&mgr->err_gap_cnt, 1, memory_order_relaxed);
    else if (err_code == ERR_RATE_LIMITED) atomic_fetch_add_explicit(&mgr->err_ratelimit_cnt, 1, memory_order_relaxed);
}

bool mb_manager_allow_write(const mb_server_manager_t *mgr) {
    return atomic_load_explicit(&mgr->bp_level, memory_order_acquire) != BP_LEVEL_RED;
}

mb_backpressure_t mb_manager_bp_level(const mb_server_manager_t *mgr) {
    return (mb_backpressure_t)atomic_load_explicit(&mgr->bp_level, memory_order_acquire);
}

static void put_be32(uint8_t *p, uint32_t v) { uint32_t x = htobe32(v); cmn_memcpy(p, &x, 4); }
static void put_be64(uint8_t *p, uint64_t v) { uint64_t x = htobe64(v); cmn_memcpy(p, &x, 8); }

size_t mb_manager_encode_metrics(mb_server_manager_t *mgr, uint8_t scope_mask,
                                 const char *target_stream,
                                 uint8_t *out_buf, size_t out_cap) {
    (void)target_stream;
    if (out_cap < 16) return 0;

    uint64_t now_s = now_unix_sec();
    uint32_t uptime = (now_s >= mgr->start_sec) ? (uint32_t)(now_s - mgr->start_sec) : 0;
    uint8_t sections = 0;
    size_t pos = 16;

    if ((scope_mask & 0x01) && pos + 4 + 72 <= out_cap) {
        out_buf[pos + 0] = 0x01;
        out_buf[pos + 1] = 0x00;
        uint16_t slen = htobe16(72);
        cmn_memcpy(out_buf + pos + 2, &slen, 2);
        pos += 4;

        put_be64(out_buf + pos + 0,  mgr->cfg.mem_limit_bytes);
        put_be64(out_buf + pos + 8,  atomic_load(&mgr->rss_bytes));
        put_be64(out_buf + pos + 16, atomic_load(&mgr->disk_free_bytes));
        put_be64(out_buf + pos + 24, mgr->wal ? mb_wal_flushed_lsn(mgr->wal) : 0);
        put_be32(out_buf + pos + 32, atomic_load(&mgr->active_producers));
        put_be32(out_buf + pos + 36, atomic_load(&mgr->active_consumers));
        put_be64(out_buf + pos + 40, atomic_load(&mgr->timeout_kicked_total));
        put_be64(out_buf + pos + 48, atomic_load(&mgr->total_pub));
        put_be64(out_buf + pos + 56, atomic_load(&mgr->total_overwrite));
        put_be64(out_buf + pos + 64, atomic_load(&mgr->total_push));
        pos += 72;
        sections++;
    }

    put_be64(out_buf + 0, now_s * 1000ULL);
    put_be32(out_buf + 8, uptime);
    out_buf[12] = (uint8_t)mb_manager_bp_level(mgr);
    out_buf[13] = sections;
    out_buf[14] = 0;
    out_buf[15] = 0;
    return pos;
}
