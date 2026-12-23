#include "mb_cold.h"
#include "mb_consumer.h"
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
#define DEFAULT_BIND   "127.0.0.1"
#define WORKER_THREADS 4
#define MAX_SUB_CONNS  4096
#define MAX_AUTH_CONNS 8192
#define AUTH_TOKEN_MAX 128

typedef struct {
    uint64_t           conn_id;
    mb_worker_t       *worker;
    mb_stream_entry_t *stream_ent;
    mb_sub_cursor_t   *cursor;
    uint32_t           stats_interval_ms;
    bool               pull_in_flight;
    bool               durable;
    char               consumer_name[MB_CONSUMER_NAME_MAX];
} active_sub_t;

typedef struct {
    uint64_t conn_id;
    uint8_t  role; /* 1=client, 2=admin */
} auth_conn_t;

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

    mb_consumer_store_t *consumers;
    char                 data_token[AUTH_TOKEN_MAX];
    char                 admin_token[AUTH_TOKEN_MAX];
    pthread_mutex_t      auth_lock;
    auth_conn_t          authed[MAX_AUTH_CONNS];
    size_t               authed_count;
} server_ctx_t;

static volatile sig_atomic_t g_stop = 0;

static void handle_sig(int sig) {
    (void)sig;
    g_stop = 1;
}

static int token_equal(const char *a, const char *b) {
    if (!a || !b) return 0;
    size_t la = strlen(a), lb = strlen(b);
    if (la != lb) return 0;
    unsigned char diff = 0;
    for (size_t i = 0; i < la; i++) diff |= (unsigned char)(a[i] ^ b[i]);
    return diff == 0;
}

static uint8_t auth_role_of(server_ctx_t *ctx, uint64_t conn_id) {
    pthread_mutex_lock(&ctx->auth_lock);
    uint8_t role = 0;
    for (size_t i = 0; i < ctx->authed_count; i++) {
        if (ctx->authed[i].conn_id == conn_id) {
            role = ctx->authed[i].role;
            break;
        }
    }
    pthread_mutex_unlock(&ctx->auth_lock);
    return role;
}

static void auth_set(server_ctx_t *ctx, uint64_t conn_id, uint8_t role) {
    pthread_mutex_lock(&ctx->auth_lock);
    for (size_t i = 0; i < ctx->authed_count; i++) {
        if (ctx->authed[i].conn_id == conn_id) {
            ctx->authed[i].role = role;
            pthread_mutex_unlock(&ctx->auth_lock);
            return;
        }
    }
    if (ctx->authed_count < MAX_AUTH_CONNS) {
        ctx->authed[ctx->authed_count++] = (auth_conn_t){ .conn_id = conn_id, .role = role };
    }
    pthread_mutex_unlock(&ctx->auth_lock);
}

static void auth_clear(server_ctx_t *ctx, uint64_t conn_id) {
    pthread_mutex_lock(&ctx->auth_lock);
    for (size_t i = 0; i < ctx->authed_count; i++) {
        if (ctx->authed[i].conn_id == conn_id) {
            ctx->authed[i] = ctx->authed[ctx->authed_count - 1];
            ctx->authed_count--;
            break;
        }
    }
    pthread_mutex_unlock(&ctx->auth_lock);
}

static void send_status_only(mb_worker_t *w, uint64_t conn_id, uint8_t opcode,
                             uint16_t status, uint64_t req_id) {
    mb_frame_header_t rh = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = opcode, .flags = FLAG_HIGH_PRIO,
        .status = status, .req_id = req_id, .body_len = 0
    };
    mb_worker_send_frame(w, conn_id, &rh, NULL, true);
}

static int load_or_create_token(const char *data_dir, const char *env_name,
                                const char *file_name, char out[AUTH_TOKEN_MAX]) {
    const char *env = getenv(env_name);
    if (env && env[0]) {
        cmn_snprintf(out, AUTH_TOKEN_MAX, "%s", env);
        return 0;
    }
    char path[512];
    cmn_snprintf(path, sizeof(path), "%s/%s", data_dir, file_name);
    FILE *fp = fopen(path, "rb");
    if (fp) {
        if (fgets(out, AUTH_TOKEN_MAX, fp)) {
            size_t n = strlen(out);
            while (n > 0 && (out[n - 1] == '\n' || out[n - 1] == '\r')) out[--n] = '\0';
            fclose(fp);
            return out[0] ? 0 : -1;
        }
        fclose(fp);
    }
    int fd = open("/dev/urandom", O_RDONLY);
    unsigned char rnd[16];
    if (fd < 0 || read(fd, rnd, sizeof(rnd)) != (ssize_t)sizeof(rnd)) {
        if (fd >= 0) close(fd);
        return -1;
    }
    close(fd);
    for (int i = 0; i < 16; i++) cmn_snprintf(out + i * 2, 3, "%02x", rnd[i]);
    mkdir(data_dir, 0755);
    fp = fopen(path, "wb");
    if (!fp) return -1;
    fprintf(fp, "%s\n", out);
    fflush(fp);
    if (fsync(fileno(fp)) != 0) {
        fclose(fp);
        return -1;
    }
    fclose(fp);
    if (chmod(path, 0600) != 0) return -1;
    return 0;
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

static int read_stream_seq(mb_stream_entry_t *ent, uint64_t seq,
                           mb_msg_record_t *rhdr, uint8_t *payload, size_t cap) {
    if (mb_stream_peek_seq(ent->stream, seq, rhdr, payload, cap) == 1) return 1;
    if (ent->cold && mb_cold_read_seq(ent->cold, seq, rhdr, payload, cap) == 1) return 1;
    return -1;
}

static void send_push_record(server_ctx_t *ctx, active_sub_t *sub,
                             const mb_msg_record_t *rhdr, const uint8_t *payload) {
    size_t body_len = 40 + rhdr->payload_len;
    uint8_t *pkt = cmn_alloc(body_len);
    uint64_t seq_be = htobe64(rhdr->seq);
    uint64_t tm_be  = htobe64(rhdr->msg_tm_create);
    uint32_t crc_be = htobe32(rhdr->crc32);
    uint32_t len_be = htobe32(rhdr->payload_len);

    cmn_memcpy(pkt + 0,  &seq_be, 8);
    cmn_memcpy(pkt + 8,  &tm_be, 8);
    cmn_memcpy(pkt + 16, rhdr->msg_uuid, 16);
    cmn_memcpy(pkt + 32, &crc_be, 4);
    cmn_memcpy(pkt + 36, &len_be, 4);
    if (rhdr->payload_len > 0) cmn_memcpy(pkt + 40, payload, rhdr->payload_len);

    mb_frame_header_t fhdr = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_PUSH_MSG, .flags = FLAG_HIGH_PRIO,
        .status = STATUS_OK, .req_id = 0, .body_len = body_len
    };
    mb_worker_send_frame(sub->worker, sub->conn_id, &fhdr, pkt, true);
    mb_manager_inc_push(ctx->manager);
    cmn_free(pkt);
}

static void fanout_stream_push(server_ctx_t *ctx, mb_stream_entry_t *ent) {
    pthread_mutex_lock(&ctx->sub_lock);
    for (size_t i = 0; i < ctx->sub_count; i++) {
        active_sub_t *sub = &ctx->subs[i];
        if (sub->stream_ent != ent) continue;
        if (sub->cursor && sub->cursor->paused) continue;

        mb_msg_record_t rhdr;
        uint8_t payload[65536];
        if (sub->durable) {
            mb_durable_consumer_t dc;
            if (!mb_consumer_copy_by_conn(ctx->consumers, sub->conn_id, ent->name, &dc)) continue;
            if (!mb_consumer_group_should_deliver(ctx->consumers, &dc)) continue;
            uint64_t max_s = atomic_load(&ent->stream->max_seq);
            /* Deliver at most one unacked message: acked cursor advances only after ACK. */
            if (dc.acked_seq < max_s && dc.deliver_seq <= dc.acked_seq + 1) {
                uint64_t seq = dc.acked_seq + 1;
                uint64_t min_s = atomic_load(&ent->stream->min_seq);
                if (min_s > 0 && seq < min_s) seq = min_s;
                if (read_stream_seq(ent, seq, &rhdr, payload, sizeof(payload)) == 1) {
                    send_push_record(ctx, sub, &rhdr, payload);
                    mb_consumer_mark_delivered(ctx->consumers, ent->name, dc.name, seq);
                }
            }
            continue;
        }

        while (mb_stream_poll_next(ent->stream, sub->cursor,
                                   &rhdr, payload, sizeof(payload)) == 1) {
            send_push_record(ctx, sub, &rhdr, payload);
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

    if (hdr->opcode == OP_AUTH_REQ) {
        uint8_t role = 0;
        if (hdr->body_len > 0 && hdr->body_len < AUTH_TOKEN_MAX) {
            char tok[AUTH_TOKEN_MAX];
            memset(tok, 0, sizeof(tok));
            cmn_memcpy(tok, body, (size_t)hdr->body_len);
            if (token_equal(tok, ctx->admin_token)) role = 2;
            else if (token_equal(tok, ctx->data_token)) role = 1;
        }
        if (role) auth_set(ctx, conn_id, role);
        send_status_only(w, conn_id, OP_AUTH_RESP,
                         role ? STATUS_OK : ERR_UNAUTHENTICATED, hdr->req_id);
        return;
    }

    uint8_t role = auth_role_of(ctx, conn_id);
    if (role == 0) {
        send_status_only(w, conn_id, hdr->opcode, ERR_UNAUTHENTICATED, hdr->req_id);
        return;
    }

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

    if (hdr->opcode == OP_DELETE_STREAM_REQ) {
        if (role < 2) {
            send_status_only(w, conn_id, OP_DELETE_STREAM_RESP, ERR_FORBIDDEN, hdr->req_id);
            return;
        }
        char sname[MB_STREAM_NAME_MAX];
        size_t off = 0;
        mb_status_t st = ERR_STREAM_NOT_FOUND;
        if (extract_stream_name(body, hdr->body_len, sname, &off) == 0) {
            mb_stream_entry_t *ent = mb_router_find(ctx->router, sname);
            if (ent) mb_manager_unregister_stream(ctx->manager, ent->stream);
            st = mb_router_delete_stream(ctx->router, sname);
        }
        send_status_only(w, conn_id, OP_DELETE_STREAM_RESP, (uint16_t)st, hdr->req_id);
        return;
    }

    if (hdr->opcode == OP_CREATE_STREAM_REQ) {
        if (role < 2) {
            send_status_only(w, conn_id, OP_CREATE_STREAM_RESP, ERR_FORBIDDEN, hdr->req_id);
            return;
        }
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
            mb_msg_record_t old_hdr;
            uint8_t old_payload[65536];
            bool cold_ow = false;
            mb_stream_publish(ent->stream, ctx->dedup, uuid, msg_tm,
                              exp_seq, now_s, payload, plen, &res);
            if (res.status == ERR_SEQ_OUT_OF_RANGE && res.assigned_seq > 0 && ent->cold) {
                if (mb_cold_read_seq(ent->cold, res.assigned_seq, &old_hdr,
                                     old_payload, sizeof(old_payload)) == 1 &&
                    mb_cold_overwrite(ent->cold, res.assigned_seq, uuid, msg_tm,
                                      payload, plen) == 0) {
                    res.status = STATUS_OK;
                    res.is_overwrite = true;
                    res.notify_consumers = true;
                    cold_ow = true;
                }
            }
            if (res.status == STATUS_OK) {
                uint64_t lsn = 0;
                if (mb_wal_append_durable(ctx->wal,
                                          res.is_overwrite ? WAL_REC_OVERWRITE : WAL_REC_APPEND,
                                          ent->name, res.assigned_seq,
                                          uuid, msg_tm, payload, plen, &lsn) != 0) {
                    if (res.is_overwrite && cold_ow) {
                        mb_cold_overwrite(ent->cold, res.assigned_seq, old_hdr.msg_uuid,
                                          old_hdr.msg_tm_create, old_payload, old_hdr.payload_len);
                    } else if (res.is_overwrite && res.prev_len <= sizeof(res.prev_payload)) {
                        mb_stream_rollback_overwrite(ent->stream, res.assigned_seq, res.prev_uuid,
                                                     res.prev_tm, res.prev_payload, res.prev_len);
                    } else if (!res.is_overwrite) {
                        mb_stream_rollback_append(ent->stream, res.assigned_seq);
                        mb_dedup_remove(ctx->dedup, ent->name, uuid);
                    }
                    res.status = ERR_INTERNAL_IO;
                    mb_manager_inc_err(ctx->manager, res.status);
                } else {
                    mb_manager_inc_pub(ctx->manager, res.is_overwrite);
                }
            } else {
                mb_manager_inc_err(ctx->manager, res.status);
            }
            (void)res.prev_len;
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
        char cname[MB_CONSUMER_NAME_MAX] = {0};
        char gname[MB_CONSUMER_NAME_MAX] = {0};
        size_t extra = off + 12;
        if (hdr->body_len >= extra + 1) {
            uint8_t clen = body[extra];
            if (clen > 0 && clen < MB_CONSUMER_NAME_MAX && hdr->body_len >= extra + 1 + clen) {
                cmn_memcpy(cname, body + extra + 1, clen);
                extra += 1 + clen;
                if (hdr->body_len >= extra + 1) {
                    uint8_t glen = body[extra];
                    if (glen > 0 && glen < MB_CONSUMER_NAME_MAX && hdr->body_len >= extra + 1 + glen) {
                        cmn_memcpy(gname, body + extra + 1, glen);
                    }
                }
            }
        }

        mb_stream_mode_t auto_mode = (hdr->flags & FLAG_STRICT) ? STREAM_MODE_STRICT : STREAM_MODE_LOOSE;
        mb_stream_entry_t *ent = mb_router_get_or_create(ctx->router, sname, auto_mode, true, NULL);

        mb_status_t st = ERR_STREAM_NOT_FOUND;
        mb_sub_cursor_t *cur = NULL;
        bool durable = (cname[0] != '\0');
        if (ent) {
            uint64_t sub_begin = begin_seq;
            if (durable) {
                mb_durable_consumer_t *dc = mb_consumer_attach(
                    ctx->consumers, sname, cname, gname, begin_seq,
                    atomic_load(&ent->stream->min_seq),
                    atomic_load(&ent->stream->max_seq), conn_id);
                if (!dc) st = ERR_INTERNAL_IO;
                else {
                    sub_begin = dc->acked_seq + 1;
                    if (sub_begin == 0) sub_begin = 1;
                }
            }
            if (st != ERR_INTERNAL_IO) {
                cur = mb_stream_subscribe(ent->stream, conn_id, durable ? sub_begin : begin_seq, &st);
            }
            if (cur && st == STATUS_OK) {
                pthread_mutex_lock(&ctx->sub_lock);
                if (ctx->sub_count < MAX_SUB_CONNS) {
                    active_sub_t sub = {
                        .conn_id = conn_id, .worker = w, .stream_ent = ent,
                        .cursor = cur, .stats_interval_ms = stats_ms, .pull_in_flight = false,
                        .durable = durable
                    };
                    cmn_snprintf(sub.consumer_name, sizeof(sub.consumer_name), "%s", cname);
                    ctx->subs[ctx->sub_count++] = sub;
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

    if (hdr->opcode == OP_ACK_REQ || hdr->opcode == OP_NACK_REQ) {
        char sname[MB_STREAM_NAME_MAX];
        size_t off = 0;
        uint8_t resp_op = (hdr->opcode == OP_ACK_REQ) ? OP_ACK_RESP : OP_NACK_RESP;
        if (extract_stream_name(body, hdr->body_len, sname, &off) != 0 ||
            hdr->body_len < off + 1 + 8) {
            send_status_only(w, conn_id, resp_op, ERR_STREAM_NOT_FOUND, hdr->req_id);
            return;
        }
        uint8_t clen = body[off];
        if (clen == 0 || clen >= MB_CONSUMER_NAME_MAX || hdr->body_len < off + 1 + clen + 8) {
            send_status_only(w, conn_id, resp_op, ERR_STREAM_NOT_FOUND, hdr->req_id);
            return;
        }
        char cname[MB_CONSUMER_NAME_MAX] = {0};
        cmn_memcpy(cname, body + off + 1, clen);
        uint64_t seq_be;
        cmn_memcpy(&seq_be, body + off + 1 + clen, 8);
        uint64_t seq = be64toh(seq_be);
        mb_status_t st;
        bool to_dlq = false;
        if (hdr->opcode == OP_ACK_REQ) {
            st = mb_consumer_ack(ctx->consumers, sname, cname, seq, conn_id);
        } else {
            st = mb_consumer_nack(ctx->consumers, sname, cname, seq, conn_id, &to_dlq);
            if (st == STATUS_OK && to_dlq) {
                mb_stream_entry_t *src = mb_router_find(ctx->router, sname);
                mb_msg_record_t rhdr;
                uint8_t payload[65536];
                if (src && read_stream_seq(src, seq, &rhdr, payload, sizeof(payload)) == 1) {
                    char dlq[MB_STREAM_NAME_MAX + 8];
                    int dn = cmn_snprintf(dlq, sizeof(dlq), "%s.dlq", sname);
                    mb_stream_entry_t *dent = NULL;
                    if (dn > 0 && (size_t)dn < MB_STREAM_NAME_MAX) {
                        dent = mb_router_get_or_create(ctx->router, dlq, STREAM_MODE_LOOSE, true, NULL);
                    }
                    if (dent) {
                        mb_pub_result_t dres;
                        uint8_t duuid[16];
                        cmn_memcpy(duuid, rhdr.msg_uuid, 16);
                        duuid[15] ^= 0x5a;
                        mb_stream_publish(dent->stream, ctx->dedup, duuid, now_s, 0, now_s,
                                          payload, rhdr.payload_len, &dres);
                        if (dres.status == STATUS_OK) {
                            uint64_t lsn = 0;
                            mb_wal_append_durable(ctx->wal, WAL_REC_APPEND, dent->name, dres.assigned_seq,
                                                  duuid, now_s, payload, rhdr.payload_len, &lsn);
                        }
                        (void)dres.prev_len;
                    }
                }
            }
        }
        send_status_only(w, conn_id, resp_op, (uint16_t)st, hdr->req_id);
        if (st == STATUS_OK) {
            mb_stream_entry_t *ent = mb_router_find(ctx->router, sname);
            if (ent) fanout_stream_push(ctx, ent);
        }
        return;
    }

    if (hdr->opcode == OP_ADMIN_METRICS_REQ && hdr->body_len >= 4) {
        if (role < 2) {
            send_status_only(w, conn_id, OP_ADMIN_METRICS_RESP, ERR_FORBIDDEN, hdr->req_id);
            return;
        }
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
    auth_clear(ctx, conn_id);
    mb_consumer_detach(ctx->consumers, conn_id);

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
    const char *bind_addr = (argc > 3) ? argv[3] : getenv("MSGBUS_BIND");
    if (!bind_addr || !bind_addr[0]) bind_addr = DEFAULT_BIND;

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
    pthread_mutex_init(&ctx.auth_lock, NULL);

    if (load_or_create_token(data_dir, "MSGBUS_AUTH_TOKEN", "auth.token", ctx.data_token) != 0) {
        fprintf(stderr, "failed to load auth token\n");
        return 1;
    }
    {
        const char *admin_env = getenv("MSGBUS_ADMIN_TOKEN");
        char admin_path[512];
        cmn_snprintf(admin_path, sizeof(admin_path), "%s/admin.token", data_dir);
        if (admin_env && admin_env[0]) {
            cmn_snprintf(ctx.admin_token, sizeof(ctx.admin_token), "%s", admin_env);
        } else if (access(admin_path, R_OK) == 0) {
            FILE *af = fopen(admin_path, "rb");
            if (!af || !fgets(ctx.admin_token, AUTH_TOKEN_MAX, af)) {
                cmn_snprintf(ctx.admin_token, sizeof(ctx.admin_token), "%s", ctx.data_token);
            } else {
                size_t n = strlen(ctx.admin_token);
                while (n > 0 && (ctx.admin_token[n - 1] == '\n' || ctx.admin_token[n - 1] == '\r')) {
                    ctx.admin_token[--n] = '\0';
                }
            }
            if (af) fclose(af);
        } else {
            cmn_snprintf(ctx.admin_token, sizeof(ctx.admin_token), "%s", ctx.data_token);
        }
    }
    ctx.consumers = mb_consumer_store_open(data_dir);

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

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    if (inet_pton(AF_INET, bind_addr, &addr.sin_addr) != 1) {
        fprintf(stderr, "invalid bind address %s\n", bind_addr);
        return 1;
    }
    if (bind(srv_fd, (struct sockaddr *)&addr, sizeof(addr)) != 0 || listen(srv_fd, 512) != 0) {
        perror("bind/listen failed");
        return 1;
    }

    printf("[MSGBUS] Server listening on %s:%d (data_dir=%s, auth=token, tls=off)\n",
           bind_addr, port, data_dir);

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
    mb_consumer_store_close(ctx.consumers);
    mb_dedup_destroy(ctx.dedup);
    mb_wal_close(ctx.wal);
    return 0;
}
