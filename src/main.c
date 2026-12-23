#include "mb_cold.h"
#include "mb_crc32.h"
#include "mb_dedup.h"
#include "mb_manager.h"
#include "mb_protocol.h"
#include "mb_recovery.h"
#include "mb_router.h"
#include "mb_stream.h"
#include "mb_wal.h"
#include "mb_worker.h"
#include "cmn_base.h"
#include "cmn_sock.h"

#define DEFAULT_PORT   9092
#define WORKER_THREADS 4
#define MAX_SUB_CONNS  4096

typedef struct {
    uint64_t           conn_id;
    mb_worker_t       *worker;
    mb_stream_entry_t *stream_ent;
    mb_sub_cursor_t   *cursor;
    uint32_t           stats_interval_ms;
    bool               pull_in_flight;
} active_sub_t;

typedef struct {
    mb_worker_t         *workers[WORKER_THREADS];
    mb_router_t         *router;
    mb_dedup_table_t    *dedup;
    mb_wal_t            *wal;
    mb_rate_limiter_t    cold_limiter;
    mb_server_manager_t *manager;

    pthread_mutex_t      sub_lock;
    active_sub_t         subs[MAX_SUB_CONNS];
    size_t               sub_count;
} server_ctx_t;

static volatile sig_atomic_t g_stop = 0;

static void handle_sig(int sig) {
    (void)sig;
    g_stop = 1;
}

static uint64_t current_unix_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (uint64_t)ts.tv_sec;
}

static int extract_stream_name(const uint8_t *body, uint64_t body_len,
                               char out_name[MB_STREAM_NAME_MAX],
                               size_t *out_consumed) {
    if (body_len < 2) return -1;
    uint16_t nlen_be;
    cmn_memcpy(&nlen_be, body, 2);
    uint16_t nlen = be16toh(nlen_be);
    if (nlen == 0 || nlen >= MB_STREAM_NAME_MAX || body_len < (uint64_t)(2 + nlen)) {
        return -1;
    }
    cmn_memcpy(out_name, body + 2, nlen);
    out_name[nlen] = '\0';
    *out_consumed = 2 + nlen;
    return 0;
}

static void fanout_stream_push(server_ctx_t *ctx, mb_stream_entry_t *ent) {
    pthread_mutex_lock(&ctx->sub_lock);
    for (size_t i = 0; i < ctx->sub_count; i++) {
        active_sub_t *sub = &ctx->subs[i];
        if (sub->stream_ent != ent) continue;

        mb_msg_record_t rhdr;
        uint8_t payload[65536];
        while (mb_stream_poll_next(ent->stream, sub->cursor,
                                   &rhdr, payload, sizeof(payload)) == 1) {
            size_t body_len = 40 + rhdr.payload_len;
            uint8_t *pkt = cmn_alloc(body_len);
            uint64_t seq_be = htobe64(rhdr.seq);
            uint64_t tm_be  = htobe64(rhdr.msg_tm_create);
            uint32_t crc_be = htobe32(rhdr.crc32);
            uint32_t len_be = htobe32(rhdr.payload_len);

            cmn_memcpy(pkt + 0,  &seq_be, 8);
            cmn_memcpy(pkt + 8,  &tm_be, 8);
            cmn_memcpy(pkt + 16, rhdr.msg_uuid, 16);
            cmn_memcpy(pkt + 32, &crc_be, 4);
            cmn_memcpy(pkt + 36, &len_be, 4);
            if (rhdr.payload_len > 0) cmn_memcpy(pkt + 40, payload, rhdr.payload_len);

            mb_frame_header_t fhdr = {
                .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
                .opcode = OP_PUSH_MSG, .flags = FLAG_HIGH_PRIO,
                .status = STATUS_OK, .req_id = 0, .body_len = body_len
            };
            mb_worker_send_frame(sub->worker, sub->conn_id, &fhdr, pkt, true);
            mb_manager_inc_push(ctx->manager);
            cmn_free(pkt);
        }
    }
    pthread_mutex_unlock(&ctx->sub_lock);
}

static void notify_stream_updated(server_ctx_t *ctx, mb_stream_entry_t *ent,
                                  uint64_t orig_seq, uint64_t new_tm, const uint8_t uuid[16]) {
    uint8_t pkt[32];
    uint64_t s_be  = htobe64(orig_seq);
    uint64_t tm_be = htobe64(new_tm);
    cmn_memcpy(pkt + 0,  &s_be, 8);
    cmn_memcpy(pkt + 8,  &tm_be, 8);
    cmn_memcpy(pkt + 16, uuid, 16);

    mb_frame_header_t hdr = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_MSG_UPDATED, .flags = FLAG_HIGH_PRIO,
        .status = STATUS_OK, .req_id = 0, .body_len = 32
    };

    pthread_mutex_lock(&ctx->sub_lock);
    for (size_t i = 0; i < ctx->sub_count; i++) {
        active_sub_t *sub = &ctx->subs[i];
        if (sub->stream_ent == ent && sub->cursor->current_seq > orig_seq) {
            mb_worker_send_frame(sub->worker, sub->conn_id, &hdr, pkt, true);
        }
    }
    pthread_mutex_unlock(&ctx->sub_lock);
}

static void on_stats_tick(mb_stream_t *stream, void *user_ctx) {
    server_ctx_t *ctx = (server_ctx_t *)user_ctx;
    uint64_t min_s = atomic_load_explicit(&stream->min_seq, memory_order_acquire);
    uint64_t max_s = atomic_load_explicit(&stream->max_seq, memory_order_acquire);

    pthread_mutex_lock(&ctx->sub_lock);
    for (size_t i = 0; i < ctx->sub_count; i++) {
        active_sub_t *sub = &ctx->subs[i];
        if (sub->stream_ent->stream != stream || sub->stats_interval_ms == 0) continue;

        uint8_t pkt[24];
        uint64_t b_be = htobe64(min_s);
        uint64_t c_be = htobe64(sub->cursor->current_seq);
        uint64_t m_be = htobe64(max_s);
        cmn_memcpy(pkt + 0,  &b_be, 8);
        cmn_memcpy(pkt + 8,  &c_be, 8);
        cmn_memcpy(pkt + 16, &m_be, 8);

        mb_frame_header_t hdr = {
            .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
            .opcode = OP_STATS_NOTIFY, .flags = FLAG_HIGH_PRIO,
            .status = STATUS_OK, .req_id = 0, .body_len = 24
        };
        mb_worker_send_frame(sub->worker, sub->conn_id, &hdr, pkt, true);
    }
    pthread_mutex_unlock(&ctx->sub_lock);
}

static void on_client_frame(mb_worker_t *w, uint64_t conn_id,
                            const mb_frame_header_t *hdr,
                            const uint8_t *body, void *user_ctx) {
    server_ctx_t *ctx = (server_ctx_t *)user_ctx;
    mb_manager_session_touch(ctx->manager, conn_id);
    uint64_t now_s = current_unix_sec();

    if (hdr->opcode == OP_PING && hdr->body_len >= 8) {
        uint8_t resp[16];
        cmn_memcpy(resp, body, 8);
        uint64_t s_be = htobe64(now_s);
        cmn_memcpy(resp + 8, &s_be, 8);

        mb_frame_header_t rh = {
            .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
            .opcode = OP_PONG, .flags = FLAG_HIGH_PRIO,
            .status = STATUS_OK, .req_id = hdr->req_id, .body_len = 16
        };
        mb_worker_send_frame(w, conn_id, &rh, resp, true);
        return;
    }

    if (hdr->opcode == OP_FLOW_CTRL) {
        char sname[MB_STREAM_NAME_MAX];
        size_t off = 0;
        if (extract_stream_name(body, hdr->body_len, sname, &off) != 0 ||
            hdr->body_len < off + 1) return;
        uint8_t action = body[off];
        mb_stream_entry_t *ent = mb_router_find(ctx->router, sname);

        pthread_mutex_lock(&ctx->sub_lock);
        for (size_t i = 0; i < ctx->sub_count; i++) {
            if (ctx->subs[i].conn_id == conn_id && ctx->subs[i].stream_ent == ent) {
                ctx->subs[i].cursor->paused = (action == 1);
                break;
            }
        }
        pthread_mutex_unlock(&ctx->sub_lock);
        if (action == 2 && ent) fanout_stream_push(ctx, ent);
        return;
    }

    if (hdr->opcode == OP_CREATE_STREAM_REQ) {
        char sname[MB_STREAM_NAME_MAX];
        size_t off = 0;
        if (extract_stream_name(body, hdr->body_len, sname, &off) != 0 ||
            hdr->body_len < off + 10) return;

        mb_stream_mode_t req_mode = (body[off] == 1) ? STREAM_MODE_STRICT : STREAM_MODE_LOOSE;
        bool if_not_exists = (body[off + 1] & 0x01) != 0;
        uint64_t cold_cap_be;
        cmn_memcpy(&cold_cap_be, body + off + 2, 8);
        uint64_t max_cold_bytes = be64toh(cold_cap_be);

        mb_stream_entry_t *ent = NULL;
        bool created = false;
        mb_status_t st = mb_router_create_stream_explicit(
            ctx->router, sname, req_mode, max_cold_bytes, if_not_exists, &ent, &created);

        uint8_t resp[28] = {0};
        if (ent) {
            resp[0] = (uint8_t)ent->stream->mode;
            resp[1] = created ? 1 : 0;
            uint64_t min_be = htobe64(atomic_load(&ent->stream->min_seq));
            uint64_t max_be = htobe64(atomic_load(&ent->stream->max_seq));
            uint64_t cap_be = htobe64(ent->max_cold_bytes);
            cmn_memcpy(resp + 4,  &min_be, 8);
            cmn_memcpy(resp + 12, &max_be, 8);
            cmn_memcpy(resp + 20, &cap_be, 8);
        }

        mb_frame_header_t rh = {
            .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
            .opcode = OP_CREATE_STREAM_RESP, .flags = FLAG_HIGH_PRIO,
            .status = (uint16_t)st, .req_id = hdr->req_id, .body_len = 28
        };
        mb_worker_send_frame(w, conn_id, &rh, resp, true);
        return;
    }

    if (hdr->opcode == OP_PUB_REQ) {
        char sname[MB_STREAM_NAME_MAX];
        size_t off = 0;
        if (extract_stream_name(body, hdr->body_len, sname, &off) != 0 ||
            hdr->body_len < off + 36) return;

        const uint8_t *p = body + off;
        const uint8_t *uuid = p;
        uint64_t tm_be, exp_be;
        uint32_t plen_be;
        cmn_memcpy(&tm_be,   p + 16, 8);
        cmn_memcpy(&exp_be,  p + 24, 8);
        cmn_memcpy(&plen_be, p + 32, 4);

        uint64_t msg_tm  = be64toh(tm_be);
        uint64_t exp_seq = be64toh(exp_be);
        uint32_t plen    = be32toh(plen_be);
        if (hdr->body_len < off + 36 + plen) return;
        const uint8_t *payload = p + 36;

        mb_stream_mode_t auto_mode = (hdr->flags & FLAG_STRICT) ? STREAM_MODE_STRICT : STREAM_MODE_LOOSE;
        mb_stream_entry_t *ent = mb_router_get_or_create(ctx->router, sname, auto_mode, true, NULL);

        mb_pub_result_t res;
        memset(&res, 0, sizeof(res));
        res.server_now_sec = now_s;

        if (!ent || !mb_manager_allow_write(ctx->manager)) {
            res.status = ERR_INTERNAL_IO;
        } else {
            mb_stream_publish(ent->stream, ctx->dedup, uuid, msg_tm,
                              exp_seq, now_s, payload, plen, &res);
            if (res.status == STATUS_OK) {
                uint64_t lsn = 0;
                if (mb_wal_append(ctx->wal,
                                  res.is_overwrite ? WAL_REC_OVERWRITE : WAL_REC_APPEND,
                                  ent->name, res.assigned_seq,
                                  uuid, msg_tm, payload, plen, &lsn) != 0) {
                    res.status = ERR_INTERNAL_IO;
                    mb_manager_inc_err(ctx->manager, res.status);
                } else {
                    mb_manager_inc_pub(ctx->manager, res.is_overwrite);
                }
            } else {
                mb_manager_inc_err(ctx->manager, res.status);
            }
        }

        uint8_t resp[32];
        uint64_t a_be = htobe64(res.assigned_seq);
        uint64_t r_be = htobe64(res.req_seq);
        uint64_t m_be = htobe64(res.max_seq);
        uint64_t t_be = htobe64(res.server_now_sec);
        cmn_memcpy(resp + 0,  &a_be, 8);
        cmn_memcpy(resp + 8,  &r_be, 8);
        cmn_memcpy(resp + 16, &m_be, 8);
        cmn_memcpy(resp + 24, &t_be, 8);

        mb_frame_header_t rh = {
            .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
            .opcode = OP_PUB_RESP,
            .flags = FLAG_HIGH_PRIO | (res.is_overwrite ? FLAG_OVERWRITE : 0),
            .status = (uint16_t)res.status,
            .req_id = hdr->req_id,
            .body_len = 32
        };
        mb_worker_send_frame(w, conn_id, &rh, resp, true);

        if (res.status == STATUS_OK && ent) {
            if (res.is_overwrite && res.notify_consumers) {
                notify_stream_updated(ctx, ent, res.assigned_seq, msg_tm, uuid);
            } else {
                fanout_stream_push(ctx, ent);
            }
        }
        return;
    }

    if (hdr->opcode == OP_SUB_REQ) {
        char sname[MB_STREAM_NAME_MAX];
        size_t off = 0;
        if (extract_stream_name(body, hdr->body_len, sname, &off) != 0 ||
            hdr->body_len < off + 12) return;
        uint64_t begin_be;
        uint32_t stats_be;
        cmn_memcpy(&begin_be, body + off, 8);
        cmn_memcpy(&stats_be, body + off + 8, 4);
        uint64_t begin_seq = be64toh(begin_be);
        uint32_t stats_ms  = be32toh(stats_be);

        mb_stream_mode_t auto_mode = (hdr->flags & FLAG_STRICT) ? STREAM_MODE_STRICT : STREAM_MODE_LOOSE;
        mb_stream_entry_t *ent = mb_router_get_or_create(ctx->router, sname, auto_mode, true, NULL);

        mb_status_t st = ERR_STREAM_NOT_FOUND;
        mb_sub_cursor_t *cur = NULL;
        if (ent) {
            cur = mb_stream_subscribe(ent->stream, conn_id, begin_seq, &st);
            if (cur && st == STATUS_OK) {
                pthread_mutex_lock(&ctx->sub_lock);
                if (ctx->sub_count < MAX_SUB_CONNS) {
                    ctx->subs[ctx->sub_count++] = (active_sub_t){
                        .conn_id = conn_id, .worker = w, .stream_ent = ent,
                        .cursor = cur, .stats_interval_ms = stats_ms, .pull_in_flight = false
                    };
                } else {
                    pthread_mutex_unlock(&ctx->sub_lock);
                    mb_stream_unsubscribe(ent->stream, conn_id);
                    cur = NULL;
                    st = ERR_INTERNAL_IO;
                }
                if (st == STATUS_OK) pthread_mutex_unlock(&ctx->sub_lock);
            }
        }

        uint8_t resp[24] = {0};
        if (ent) {
            uint64_t min_be = htobe64(atomic_load(&ent->stream->min_seq));
            uint64_t cur_be = htobe64(cur ? cur->current_seq : 0);
            uint64_t max_be = htobe64(atomic_load(&ent->stream->max_seq));
            cmn_memcpy(resp + 0,  &min_be, 8);
            cmn_memcpy(resp + 8,  &cur_be, 8);
            cmn_memcpy(resp + 16, &max_be, 8);
        }

        mb_frame_header_t rh = {
            .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
            .opcode = OP_SUB_RESP, .flags = FLAG_HIGH_PRIO,
            .status = (uint16_t)st, .req_id = hdr->req_id, .body_len = 24
        };
        mb_worker_send_frame(w, conn_id, &rh, resp, true);
        if (st == STATUS_OK && ent) fanout_stream_push(ctx, ent);
        return;
    }

    if (hdr->opcode == OP_QUERY_MAX_REQ) {
        char sname[MB_STREAM_NAME_MAX];
        size_t off = 0;
        if (extract_stream_name(body, hdr->body_len, sname, &off) != 0) return;

        mb_stream_entry_t *ent = mb_router_find(ctx->router, sname);
        uint8_t resp[32] = {0};
        mb_status_t st = ent ? STATUS_OK : ERR_STREAM_NOT_FOUND;
        if (ent) {
            uint64_t b_be = htobe64(atomic_load(&ent->stream->min_seq));
            uint64_t m_be = htobe64(atomic_load(&ent->stream->max_seq));
            uint64_t c_be = htobe64(atomic_load(&ent->stream->total_msgs));
            uint64_t y_be = htobe64(atomic_load(&ent->stream->total_bytes));
            cmn_memcpy(resp + 0,  &b_be, 8);
            cmn_memcpy(resp + 8,  &m_be, 8);
            cmn_memcpy(resp + 16, &c_be, 8);
            cmn_memcpy(resp + 24, &y_be, 8);
        }
        mb_frame_header_t rh = {
            .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
            .opcode = OP_QUERY_MAX_RESP, .flags = FLAG_HIGH_PRIO,
            .status = (uint16_t)st, .req_id = hdr->req_id, .body_len = 32
        };
        mb_worker_send_frame(w, conn_id, &rh, resp, true);
        return;
    }

    if (hdr->opcode == OP_PULL_REQ) {
        char sname[MB_STREAM_NAME_MAX];
        size_t off = 0;
        if (extract_stream_name(body, hdr->body_len, sname, &off) != 0 ||
            hdr->body_len < off + 16) return;
        uint64_t b_be, e_be;
        cmn_memcpy(&b_be, body + off, 8);
        cmn_memcpy(&e_be, body + off + 8, 8);
        uint64_t begin_seq = be64toh(b_be);
        uint64_t end_seq   = be64toh(e_be);

        mb_stream_entry_t *ent = mb_router_find(ctx->router, sname);
        if (!ent) {
            uint8_t empty[32] = {0};
            mb_frame_header_t rh = {
                .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
                .opcode = OP_PULL_RESP, .flags = 0,
                .status = ERR_STREAM_NOT_FOUND, .req_id = hdr->req_id, .body_len = 32
            };
            mb_worker_send_frame(w, conn_id, &rh, empty, false);
            return;
        }

        pthread_mutex_lock(&ctx->sub_lock);
        bool found_sub = false;
        bool already_pulling = false;
        for (size_t i = 0; i < ctx->sub_count; i++) {
            if (ctx->subs[i].conn_id == conn_id && ctx->subs[i].stream_ent == ent) {
                found_sub = true;
                already_pulling = ctx->subs[i].pull_in_flight;
                if (!already_pulling) ctx->subs[i].pull_in_flight = true;
                break;
            }
        }
        pthread_mutex_unlock(&ctx->sub_lock);
        if (found_sub && already_pulling) {
            uint8_t empty[32] = {0};
            mb_frame_header_t rh = {
                .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
                .opcode = OP_PULL_RESP, .flags = 0,
                .status = ERR_PULL_IN_FLIGHT, .req_id = hdr->req_id, .body_len = 32
            };
            mb_worker_send_frame(w, conn_id, &rh, empty, false);
            return;
        }

        const size_t max_bytes = 2U * 1024U * 1024U;
        uint8_t *resp_buf = cmn_alloc(32 + max_bytes);
        mb_pull_result_t pres;
        uint32_t retry_ms = 0;

        mb_cold_hot_pull_range(ent->cold, ent->stream, &ctx->cold_limiter,
                               begin_seq, end_seq, max_bytes, 5000,
                               resp_buf + 32, max_bytes, &pres, &retry_ms);
        mb_manager_inc_pull(ctx->manager);
        if (pres.status == ERR_RATE_LIMITED) mb_manager_inc_err(ctx->manager, ERR_RATE_LIMITED);

        uint64_t ab_be = htobe64(pres.actual_begin);
        uint64_t ae_be = htobe64(pres.actual_end);
        uint64_t nb_be = htobe64(pres.next_begin);
        uint32_t rt_be = htobe32(retry_ms);
        uint32_t mc_be = htobe32(pres.msg_count);
        cmn_memcpy(resp_buf + 0,  &ab_be, 8);
        cmn_memcpy(resp_buf + 8,  &ae_be, 8);
        cmn_memcpy(resp_buf + 16, &nb_be, 8);
        cmn_memcpy(resp_buf + 24, &rt_be, 4);
        cmn_memcpy(resp_buf + 28, &mc_be, 4);

        mb_frame_header_t rh = {
            .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
            .opcode = OP_PULL_RESP,
            .flags = pres.has_more ? FLAG_HAS_MORE : 0,
            .status = (uint16_t)pres.status,
            .req_id = hdr->req_id,
            .body_len = 32 + pres.used_bytes
        };
        mb_worker_send_frame(w, conn_id, &rh, resp_buf, false);
        cmn_free(resp_buf);

        pthread_mutex_lock(&ctx->sub_lock);
        for (size_t i = 0; i < ctx->sub_count; i++) {
            if (ctx->subs[i].conn_id == conn_id && ctx->subs[i].stream_ent == ent) {
                ctx->subs[i].pull_in_flight = false;
                break;
            }
        }
        pthread_mutex_unlock(&ctx->sub_lock);
        return;
    }

    if (hdr->opcode == OP_ADMIN_METRICS_REQ && hdr->body_len >= 4) {
        uint8_t scope = body[0];
        uint8_t mbuf[4096];
        size_t mlen = mb_manager_encode_metrics(ctx->manager, scope, NULL, mbuf, sizeof(mbuf));

        mb_frame_header_t rh = {
            .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
            .opcode = OP_ADMIN_METRICS_RESP, .flags = FLAG_HIGH_PRIO,
            .status = STATUS_OK, .req_id = hdr->req_id, .body_len = mlen
        };
        mb_worker_send_frame(w, conn_id, &rh, mbuf, true);
    }
}

static void on_client_close(mb_worker_t *w, uint64_t conn_id, void *user_ctx) {
    (void)w;
    server_ctx_t *ctx = (server_ctx_t *)user_ctx;
    mb_manager_session_remove(ctx->manager, conn_id);

    pthread_mutex_lock(&ctx->sub_lock);
    size_t i = 0;
    while (i < ctx->sub_count) {
        if (ctx->subs[i].conn_id == conn_id) {
            mb_stream_unsubscribe(ctx->subs[i].stream_ent->stream, conn_id);
            ctx->subs[i] = ctx->subs[ctx->sub_count - 1];
            ctx->sub_count--;
        } else {
            i++;
        }
    }
    pthread_mutex_unlock(&ctx->sub_lock);
}

int main(int argc, char **argv) {
    int port = (argc > 1) ? atoi(argv[1]) : DEFAULT_PORT;
    const char *data_dir = (argc > 2) ? argv[2] : "./msgbus_data";

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_sig;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0; /* no SA_RESTART: allow accept() to observe shutdown */
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    mb_crc32_init();

    server_ctx_t ctx;
    memset(&ctx, 0, sizeof(ctx));
    pthread_mutex_init(&ctx.sub_lock, NULL);

    ctx.dedup = mb_dedup_create(65536);
    mb_limiter_init(&ctx.cold_limiter, 20U * 1024U * 1024U, 4U * 1024U * 1024U);
    ctx.wal = mb_wal_open(data_dir, 4U * 1024U * 1024U);
    if (!ctx.wal) {
        fprintf(stderr, "failed to open WAL in %s\n", data_dir);
        return 1;
    }

    mb_manager_cfg_t mcfg = {
        .mem_limit_bytes       = 2ULL * 1024ULL * 1024ULL * 1024ULL,
        .disk_min_free_bytes   = 512ULL * 1024ULL * 1024ULL,
        .session_timeout_ms    = 15000,
        .wal_flush_interval_ms = 100,
        .cold_read_rate_bps    = 20U * 1024U * 1024U
    };
    ctx.manager = mb_manager_create(&mcfg, ctx.wal, ctx.dedup, &ctx.cold_limiter);
    mb_manager_set_stats_callback(ctx.manager, on_stats_tick, &ctx);
    ctx.router  = mb_router_create(data_dir, ctx.dedup, ctx.manager);

    mb_router_get_or_create(ctx.router, "default", STREAM_MODE_STRICT, true, NULL);
    mb_manager_start(ctx.manager);

    for (int i = 0; i < WORKER_THREADS; i++) {
        mb_worker_cfg_t wcfg = {
            .worker_id = i,
            .cpu_core  = i,
            .on_frame  = on_client_frame,
            .on_close  = on_client_close,
            .user_ctx  = &ctx
        };
        ctx.workers[i] = mb_worker_create(&wcfg);
        mb_worker_start(ctx.workers[i]);
    }

    int srv_fd = socket(AF_INET, SOCK_STREAM, 0);
    sock_set_reuseaddr(srv_fd);

    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_addr.s_addr = INADDR_ANY,
        .sin_port = htons((uint16_t)port)
    };
    if (bind(srv_fd, (struct sockaddr *)&addr, sizeof(addr)) != 0 || listen(srv_fd, 512) != 0) {
        perror("bind/listen failed");
        return 1;
    }

    printf("[MSGBUS] Server listening on 0.0.0.0:%d (data_dir=%s)\n", port, data_dir);

    uint64_t next_conn_id = 1;
    while (!g_stop) {
        struct sockaddr_in cli_addr;
        socklen_t cli_len = sizeof(cli_addr);
        int cfd = accept(srv_fd, (struct sockaddr *)&cli_addr, &cli_len);
        if (cfd < 0) {
            if (errno == EINTR) continue;
            break;
        }
        uint64_t cid = next_conn_id++;
        mb_worker_t *target_w = ctx.workers[cid % WORKER_THREADS];
        mb_manager_session_add(ctx.manager, cid, SESSION_ROLE_PRODUCER, target_w);
        mb_worker_accept_fd(target_w, cfd, cid);
    }

    close(srv_fd);
    for (int i = 0; i < WORKER_THREADS; i++) {
        mb_worker_stop(ctx.workers[i]);
        mb_worker_destroy(ctx.workers[i]);
    }
    mb_manager_stop(ctx.manager);
    mb_manager_destroy(ctx.manager);
    mb_router_destroy(ctx.router);
    mb_dedup_destroy(ctx.dedup);
    mb_wal_close(ctx.wal);
    return 0;
}
