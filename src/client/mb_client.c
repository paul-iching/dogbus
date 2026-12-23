#include "cmn_base.h"
#include "mb_client.h"
#include "mb_crc32.h"
#include "cmn_base.h"
#include <netinet/tcp.h>

#define REORDER_BUF_CAP 2048

typedef struct {
    bool     occupied;
    uint64_t seq;
    uint64_t tm_create;
    uint8_t  uuid[16];
    uint8_t *payload;
    uint32_t payload_len;
} reorder_slot_t;

struct mb_client {
    int               fd;
    pthread_mutex_t   tx_lock;
    pthread_t         io_tid;
    atomic_bool       running;
    atomic_uint_fast64_t next_req_id;

    char              stream_name[MB_STREAM_NAME_MAX];
    char              consumer_name[64];
    bool              auto_ack;
    bool              auto_ack_set;
    atomic_int        state;
    atomic_uint_fast64_t local_expected_seq;
    uint64_t          last_push_recv_ms;
    bool              pull_in_flight;
    uint64_t          pull_target_end;

    reorder_slot_t    reorder_ring[REORDER_BUF_CAP];
    mb_on_deliver_fn  deliver_cb;
    void             *deliver_ctx;

    pthread_mutex_t   sync_lock;
    pthread_cond_t    sync_cond;
    bool              sync_done;
    uint64_t          sync_req_id;
    mb_frame_header_t sync_hdr;
    uint8_t           sync_body[256];
};

static uint64_t now_mono_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)ts.tv_nsec / 1000000ULL;
}

static int send_all_frame(mb_client_t *cli, const mb_frame_header_t *hdr, const void *body) {
    uint8_t hbuf[MB_FRAME_HEADER_SIZE];
    mb_encode_header(hbuf, hdr);

    pthread_mutex_lock(&cli->tx_lock);
    size_t sent = 0;
    while (sent < MB_FRAME_HEADER_SIZE) {
        ssize_t n = send(cli->fd, hbuf + sent, MB_FRAME_HEADER_SIZE - sent, MSG_NOSIGNAL);
        if (n <= 0) {
            pthread_mutex_unlock(&cli->tx_lock);
            return -1;
        }
        sent += (size_t)n;
    }
    sent = 0;
    while (sent < hdr->body_len) {
        ssize_t n = send(cli->fd, (const uint8_t *)body + sent,
                         (size_t)hdr->body_len - sent, MSG_NOSIGNAL);
        if (n <= 0) {
            pthread_mutex_unlock(&cli->tx_lock);
            return -1;
        }
        sent += (size_t)n;
    }
    pthread_mutex_unlock(&cli->tx_lock);
    return 0;
}

static void send_ack_nack(mb_client_t *cli, uint8_t opcode,
                          const char *stream_name, const char *consumer_name, uint64_t seq);

static void send_pull_request(mb_client_t *cli, uint64_t begin_seq, uint64_t end_seq) {
    if (cli->pull_in_flight || begin_seq > end_seq) return;
    cli->pull_in_flight = true;
    cli->pull_target_end = end_seq;

    uint16_t slen = (uint16_t)cmn_strlen(cli->stream_name);
    size_t blen = 2 + slen + 16;
    uint8_t *buf = cmn_alloc(blen);
    uint16_t slen_be = htobe16(slen);
    uint64_t b_be = htobe64(begin_seq);
    uint64_t e_be = htobe64(end_seq);

    cmn_memcpy(buf, &slen_be, 2);
    cmn_memcpy(buf + 2, cli->stream_name, slen);
    cmn_memcpy(buf + 2 + slen, &b_be, 8);
    cmn_memcpy(buf + 2 + slen + 8, &e_be, 8);

    mb_frame_header_t hdr = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_PULL_REQ, .flags = 0, .status = 0,
        .req_id = atomic_fetch_add(&cli->next_req_id, 1),
        .body_len = blen
    };
    send_all_frame(cli, &hdr, buf);
    cmn_free(buf);
}

static void flush_reorder_buffer(mb_client_t *cli) {
    uint64_t exp = atomic_load_explicit(&cli->local_expected_seq, memory_order_relaxed);
    for (;;) {
        reorder_slot_t *slot = &cli->reorder_ring[exp % REORDER_BUF_CAP];
        if (!slot->occupied || slot->seq != exp) break;

        if (cli->deliver_cb) {
            cli->deliver_cb(slot->seq, slot->uuid, slot->tm_create,
                            slot->payload, slot->payload_len, false, cli->deliver_ctx);
        }
        if (cli->auto_ack && cli->consumer_name[0]) {
            send_ack_nack(cli, OP_ACK_REQ, cli->stream_name, cli->consumer_name, slot->seq);
        }
        cmn_free(slot->payload);
        memset(slot, 0, sizeof(*slot));
        exp++;
        atomic_store_explicit(&cli->local_expected_seq, exp, memory_order_release);
    }

    if (atomic_load(&cli->state) == CONS_STATE_GAP_HEALING && !cli->pull_in_flight) {
        atomic_store_explicit(&cli->state, CONS_STATE_LIVE_PUSH, memory_order_release);
    }
}

static void handle_push_or_gap(mb_client_t *cli, uint64_t seq, uint64_t tm,
                               const uint8_t uuid[16], const uint8_t *payload, uint32_t plen) {
    cli->last_push_recv_ms = now_mono_ms();
    uint64_t exp = atomic_load_explicit(&cli->local_expected_seq, memory_order_relaxed);

    if (seq < exp) return;
    if (seq == exp) {
        if (cli->deliver_cb) {
            cli->deliver_cb(seq, uuid, tm, payload, plen, false, cli->deliver_ctx);
        }
        if (cli->auto_ack && cli->consumer_name[0]) {
            send_ack_nack(cli, OP_ACK_REQ, cli->stream_name, cli->consumer_name, seq);
        }
        atomic_store_explicit(&cli->local_expected_seq, exp + 1, memory_order_release);
        flush_reorder_buffer(cli);
        return;
    }

    reorder_slot_t *slot = &cli->reorder_ring[seq % REORDER_BUF_CAP];
    if (!slot->occupied) {
        slot->occupied = true;
        slot->seq = seq;
        slot->tm_create = tm;
        cmn_memcpy(slot->uuid, uuid, 16);
        slot->payload_len = plen;
        slot->payload = cmn_alloc(plen > 0 ? plen : 1);
        if (plen > 0) cmn_memcpy(slot->payload, payload, plen);
    }
    atomic_store_explicit(&cli->state, CONS_STATE_GAP_HEALING, memory_order_release);
    send_pull_request(cli, exp, seq - 1);
}

static void *client_io_loop(void *arg) {
    mb_client_t *cli = (mb_client_t *)arg;
    size_t cap = 512 * 1024;
    uint8_t *buf = cmn_alloc(cap);
    size_t len = 0;
    mb_frame_parser_t parser;
    mb_parser_init(&parser);

    struct timeval tv = { .tv_sec = 0, .tv_usec = 100000 };
    setsockopt(cli->fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    while (atomic_load(&cli->running)) {
        if (len == cap) {
            cap *= 2;
            buf = cmn_realloc(buf, cap);
        }
        ssize_t n = recv(cli->fd, buf + len, cap - len, 0);
        if (n > 0) {
            len += (size_t)n;
            size_t off = 0;
            while (off < len) {
                size_t consumed = 0;
                mb_frame_header_t hdr;
                const uint8_t *body = NULL;
                int rc = mb_parser_feed(&parser, buf + off, len - off, &consumed, &hdr, &body);
                if (rc < 0) {
                    atomic_store(&cli->running, false);
                    break;
                }
                if (rc != 1) break;

                if (hdr.opcode == OP_PUSH_MSG && hdr.body_len >= 40) {
                    uint64_t s_be, tm_be;
                    uint32_t crc_be, plen_be;
                    cmn_memcpy(&s_be, body, 8);
                    cmn_memcpy(&tm_be, body + 8, 8);
                    cmn_memcpy(&crc_be, body + 32, 4);
                    cmn_memcpy(&plen_be, body + 36, 4);
                    uint32_t plen = be32toh(plen_be);
                    if (hdr.body_len >= 40ULL + plen &&
                        mb_crc32_compute(0, body + 40, plen) == be32toh(crc_be)) {
                        handle_push_or_gap(cli, be64toh(s_be), be64toh(tm_be),
                                           body + 16, body + 40, plen);
                    }
                } else if (hdr.opcode == OP_MSG_UPDATED && hdr.body_len >= 32) {
                    uint64_t orig_be;
                    cmn_memcpy(&orig_be, body, 8);
                    uint64_t orig_seq = be64toh(orig_be);
                    send_pull_request(cli, orig_seq, orig_seq);
                } else if (hdr.opcode == OP_STATS_NOTIFY && hdr.body_len >= 24) {
                    uint64_t max_be;
                    cmn_memcpy(&max_be, body + 16, 8);
                    uint64_t stream_max = be64toh(max_be);
                    uint64_t exp = atomic_load(&cli->local_expected_seq);
                    if (exp <= stream_max && (now_mono_ms() - cli->last_push_recv_ms) > 400) {
                        atomic_store(&cli->state, CONS_STATE_GAP_HEALING);
                        send_pull_request(cli, exp, stream_max);
                    }
                } else if (hdr.opcode == OP_PULL_RESP && hdr.body_len >= 32) {
                    cli->pull_in_flight = false;
                    uint64_t nb_be;
                    uint32_t count_be;
                    cmn_memcpy(&nb_be, body + 16, 8);
                    cmn_memcpy(&count_be, body + 28, 4);
                    uint32_t mcnt = be32toh(count_be);
                    const uint8_t *rp = body + 32;

                    size_t remain = (size_t)hdr.body_len - 32;
                    for (uint32_t i = 0; i < mcnt; i++) {
                        if (remain < sizeof(mb_msg_record_t)) break;
                        mb_msg_record_t rec_hdr;
                        cmn_memcpy(&rec_hdr, rp, sizeof(rec_hdr));
                        if (remain < sizeof(mb_msg_record_t) + rec_hdr.payload_len) break;
                        const mb_msg_record_t *rec = &rec_hdr;
                        uint8_t rec_uuid[16];
                        cmn_memcpy(rec_uuid, rp + 16, 16);
                        const uint8_t *rec_payload = rp + sizeof(mb_msg_record_t);
                        uint64_t exp = atomic_load(&cli->local_expected_seq);
                        if (rec->seq < exp) {
                            if (cli->deliver_cb) {
                                cli->deliver_cb(rec->seq, rec_uuid, rec->msg_tm_create,
                                                rec_payload, rec->payload_len, true, cli->deliver_ctx);
                            }
                        } else if (rec->seq == exp) {
                            if (cli->deliver_cb) {
                                cli->deliver_cb(rec->seq, rec_uuid, rec->msg_tm_create,
                                                rec_payload, rec->payload_len, false, cli->deliver_ctx);
                            }
                            atomic_store(&cli->local_expected_seq, exp + 1);
                        }
                        rp += sizeof(mb_msg_record_t) + rec->payload_len;
                        remain -= sizeof(mb_msg_record_t) + rec->payload_len;
                    }
                    flush_reorder_buffer(cli);

                    if (hdr.flags & FLAG_HAS_MORE) {
                        send_pull_request(cli, be64toh(nb_be), cli->pull_target_end);
                    }
                } else {
                    pthread_mutex_lock(&cli->sync_lock);
                    if (hdr.req_id == cli->sync_req_id) {
                        cli->sync_hdr = hdr;
                        size_t copy_n = (hdr.body_len < sizeof(cli->sync_body))
                                        ? (size_t)hdr.body_len : sizeof(cli->sync_body);
                        if (copy_n > 0) cmn_memcpy(cli->sync_body, body, copy_n);
                        cli->sync_done = true;
                        pthread_cond_signal(&cli->sync_cond);
                    }
                    pthread_mutex_unlock(&cli->sync_lock);
                }
                off += consumed;
            }
            if (off > 0) {
                cmn_memmove(buf, buf + off, len - off);
                len -= off;
            }
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            continue;
        } else {
            break;
        }
    }
    cmn_free(buf);
    return NULL;
}

static mb_status_t client_auth(mb_client_t *cli, const char *token) {
    size_t tlen = token ? cmn_strlen(token) : 0;
    uint64_t rid = atomic_fetch_add(&cli->next_req_id, 1);
    pthread_mutex_lock(&cli->sync_lock);
    cli->sync_done = false;
    cli->sync_req_id = rid;
    pthread_mutex_unlock(&cli->sync_lock);

    mb_frame_header_t hdr = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_AUTH_REQ, .flags = FLAG_HIGH_PRIO,
        .status = 0, .req_id = rid, .body_len = tlen
    };
    send_all_frame(cli, &hdr, token);

    pthread_mutex_lock(&cli->sync_lock);
    while (!cli->sync_done) pthread_cond_wait(&cli->sync_cond, &cli->sync_lock);
    mb_status_t st = (mb_status_t)cli->sync_hdr.status;
    pthread_mutex_unlock(&cli->sync_lock);
    return st;
}

mb_client_t *mb_client_connect_auth(const char *host, int port, const char *token) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return NULL;
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_port = htons((uint16_t)port)
    };
    inet_pton(AF_INET, host, &addr.sin_addr);
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(fd);
        return NULL;
    }

    mb_client_t *cli = cmn_calloc(1, sizeof(mb_client_t));
    cli->fd = fd;
    pthread_mutex_init(&cli->tx_lock, NULL);
    pthread_mutex_init(&cli->sync_lock, NULL);
    pthread_cond_init(&cli->sync_cond, NULL);
    atomic_init(&cli->running, true);
    atomic_init(&cli->next_req_id, 1);
    atomic_init(&cli->state, CONS_STATE_LIVE_PUSH);
    atomic_init(&cli->local_expected_seq, 1);
    cli->last_push_recv_ms = now_mono_ms();

    pthread_create(&cli->io_tid, NULL, client_io_loop, cli);
    const char *tok = token;
    if (!tok || !tok[0]) tok = getenv("MSGBUS_AUTH_TOKEN");
    if (!tok || !tok[0]) tok = getenv("MSGBUS_ADMIN_TOKEN");
    if (client_auth(cli, tok ? tok : "") != STATUS_OK) {
        mb_client_close(cli);
        return NULL;
    }
    return cli;
}

mb_client_t *mb_client_connect(const char *host, int port) {
    return mb_client_connect_auth(host, port, NULL);
}

void mb_client_set_auto_ack(mb_client_t *cli, bool enabled) {
    if (!cli) return;
    cli->auto_ack = enabled;
    cli->auto_ack_set = true;
}

void mb_client_close(mb_client_t *cli) {
    if (!cli) return;
    atomic_store(&cli->running, false);
    shutdown(cli->fd, SHUT_RDWR);
    pthread_join(cli->io_tid, NULL);
    close(cli->fd);
    pthread_mutex_destroy(&cli->tx_lock);
    pthread_mutex_destroy(&cli->sync_lock);
    pthread_cond_destroy(&cli->sync_cond);
    cmn_free(cli);
}

mb_status_t mb_client_create_stream(mb_client_t *cli,
                                    const char *stream_name,
                                    mb_stream_mode_t mode,
                                    uint64_t max_cold_bytes,
                                    bool if_not_exists,
                                    bool *out_created,
                                    uint64_t *out_min_seq,
                                    uint64_t *out_max_seq) {
    uint16_t slen = (uint16_t)cmn_strlen(stream_name);
    size_t blen = 2 + slen + 10;
    uint8_t *buf = cmn_alloc(blen);

    uint16_t slen_be = htobe16(slen);
    uint64_t cap_be  = htobe64(max_cold_bytes);
    cmn_memcpy(buf, &slen_be, 2);
    cmn_memcpy(buf + 2, stream_name, slen);
    buf[2 + slen]     = (mode == STREAM_MODE_STRICT) ? 1 : 0;
    buf[2 + slen + 1] = if_not_exists ? 0x01 : 0x00;
    cmn_memcpy(buf + 2 + slen + 2, &cap_be, 8);

    uint64_t rid = atomic_fetch_add(&cli->next_req_id, 1);
    pthread_mutex_lock(&cli->sync_lock);
    cli->sync_done = false;
    cli->sync_req_id = rid;
    pthread_mutex_unlock(&cli->sync_lock);

    mb_frame_header_t hdr = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_CREATE_STREAM_REQ, .flags = FLAG_HIGH_PRIO,
        .status = 0, .req_id = rid, .body_len = blen
    };
    send_all_frame(cli, &hdr, buf);
    cmn_free(buf);

    pthread_mutex_lock(&cli->sync_lock);
    while (!cli->sync_done) {
        pthread_cond_wait(&cli->sync_cond, &cli->sync_lock);
    }
    mb_status_t st = (mb_status_t)cli->sync_hdr.status;
    if (st == STATUS_OK && cli->sync_hdr.body_len >= 28) {
        if (out_created) *out_created = (cli->sync_body[1] == 1);
        uint64_t min_be, max_be;
        cmn_memcpy(&min_be, cli->sync_body + 4, 8);
        cmn_memcpy(&max_be, cli->sync_body + 12, 8);
        if (out_min_seq) *out_min_seq = be64toh(min_be);
        if (out_max_seq) *out_max_seq = be64toh(max_be);
    }
    pthread_mutex_unlock(&cli->sync_lock);
    return st;
}

int mb_client_subscribe(mb_client_t *cli, const char *stream_name,
                        uint64_t begin_seq, uint32_t stats_interval_ms,
                        mb_on_deliver_fn cb, void *cb_ctx) {
    cmn_snprintf(cli->stream_name, sizeof(cli->stream_name), "%s", stream_name);
    cli->deliver_cb = cb;
    cli->deliver_ctx = cb_ctx;
    if (begin_seq > 0 && begin_seq != UINT64_MAX) {
        atomic_store(&cli->local_expected_seq, begin_seq);
    }

    uint16_t slen = (uint16_t)cmn_strlen(stream_name);
    size_t blen = 2 + slen + 12;
    uint8_t *buf = cmn_alloc(blen);
    uint16_t slen_be = htobe16(slen);
    uint64_t b_be = htobe64(begin_seq);
    uint32_t st_be = htobe32(stats_interval_ms);

    cmn_memcpy(buf, &slen_be, 2);
    cmn_memcpy(buf + 2, stream_name, slen);
    cmn_memcpy(buf + 2 + slen, &b_be, 8);
    cmn_memcpy(buf + 2 + slen + 8, &st_be, 4);

    uint64_t rid = atomic_fetch_add(&cli->next_req_id, 1);
    pthread_mutex_lock(&cli->sync_lock);
    cli->sync_done = false;
    cli->sync_req_id = rid;
    pthread_mutex_unlock(&cli->sync_lock);

    mb_frame_header_t hdr = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_SUB_REQ, .flags = FLAG_HIGH_PRIO,
        .status = 0, .req_id = rid, .body_len = blen
    };
    send_all_frame(cli, &hdr, buf);
    cmn_free(buf);

    pthread_mutex_lock(&cli->sync_lock);
    while (!cli->sync_done) {
        pthread_cond_wait(&cli->sync_cond, &cli->sync_lock);
    }
    mb_status_t st = (mb_status_t)cli->sync_hdr.status;
    if (st == STATUS_OK && cli->sync_hdr.body_len >= 24) {
        uint64_t cur_be;
        cmn_memcpy(&cur_be, cli->sync_body + 8, 8);
        atomic_store(&cli->local_expected_seq, be64toh(cur_be));
    }
    pthread_mutex_unlock(&cli->sync_lock);
    return (st == STATUS_OK) ? 0 : -1;
}

mb_status_t mb_client_publish(mb_client_t *cli, const char *stream_name,
                              const uint8_t msg_uuid[16], uint64_t msg_tm_create,
                              uint64_t expected_seq,
                              const void *payload, uint32_t payload_len,
                              uint64_t *out_assigned_seq, uint64_t *out_max_seq) {
    uint16_t slen = (uint16_t)cmn_strlen(stream_name);
    size_t blen = 2 + slen + 16 + 8 + 8 + 4 + payload_len;
    uint8_t *buf = cmn_alloc(blen);

    uint16_t slen_be = htobe16(slen);
    uint64_t tm_be   = htobe64(msg_tm_create);
    uint64_t exp_be  = htobe64(expected_seq);
    uint32_t plen_be = htobe32(payload_len);

    cmn_memcpy(buf, &slen_be, 2);
    cmn_memcpy(buf + 2, stream_name, slen);
    uint8_t *p = buf + 2 + slen;
    cmn_memcpy(p, msg_uuid, 16);
    cmn_memcpy(p + 16, &tm_be, 8);
    cmn_memcpy(p + 24, &exp_be, 8);
    cmn_memcpy(p + 32, &plen_be, 4);
    if (payload_len > 0 && payload) cmn_memcpy(p + 36, payload, payload_len);

    uint64_t rid = atomic_fetch_add(&cli->next_req_id, 1);
    pthread_mutex_lock(&cli->sync_lock);
    cli->sync_done = false;
    cli->sync_req_id = rid;
    pthread_mutex_unlock(&cli->sync_lock);

    mb_frame_header_t hdr = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_PUB_REQ, .flags = FLAG_HIGH_PRIO,
        .status = 0, .req_id = rid, .body_len = blen
    };
    send_all_frame(cli, &hdr, buf);
    cmn_free(buf);

    pthread_mutex_lock(&cli->sync_lock);
    while (!cli->sync_done) {
        pthread_cond_wait(&cli->sync_cond, &cli->sync_lock);
    }
    mb_status_t st = (mb_status_t)cli->sync_hdr.status;
    if (cli->sync_hdr.body_len >= 32) {
        uint64_t a_be, m_be;
        cmn_memcpy(&a_be, cli->sync_body + 0, 8);
        cmn_memcpy(&m_be, cli->sync_body + 16, 8);
        if (out_assigned_seq) *out_assigned_seq = be64toh(a_be);
        if (out_max_seq) *out_max_seq = be64toh(m_be);
    }
    pthread_mutex_unlock(&cli->sync_lock);
    return st;
}

static void send_ack_nack(mb_client_t *cli, uint8_t opcode,
                          const char *stream_name, const char *consumer_name, uint64_t seq) {
    uint16_t slen = (uint16_t)cmn_strlen(stream_name);
    uint8_t clen = (uint8_t)cmn_strlen(consumer_name);
    size_t blen = 2 + slen + 1 + clen + 8;
    uint8_t *buf = cmn_alloc(blen);
    uint16_t slen_be = htobe16(slen);
    uint64_t seq_be = htobe64(seq);
    cmn_memcpy(buf, &slen_be, 2);
    cmn_memcpy(buf + 2, stream_name, slen);
    buf[2 + slen] = clen;
    cmn_memcpy(buf + 3 + slen, consumer_name, clen);
    cmn_memcpy(buf + 3 + slen + clen, &seq_be, 8);
    mb_frame_header_t hdr = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = opcode, .flags = FLAG_HIGH_PRIO,
        .status = 0, .req_id = atomic_fetch_add(&cli->next_req_id, 1),
        .body_len = blen
    };
    send_all_frame(cli, &hdr, buf);
    cmn_free(buf);
}

int mb_client_subscribe_durable(mb_client_t *cli, const char *stream_name,
                                const char *consumer_name, const char *group_name,
                                uint64_t begin_seq, uint32_t stats_interval_ms,
                                mb_on_deliver_fn cb, void *cb_ctx) {
    cmn_snprintf(cli->consumer_name, sizeof(cli->consumer_name), "%s",
                 consumer_name ? consumer_name : "");
    if (!cli->auto_ack_set) cli->auto_ack = true;
    cmn_snprintf(cli->stream_name, sizeof(cli->stream_name), "%s", stream_name);
    cli->deliver_cb = cb;
    cli->deliver_ctx = cb_ctx;
    if (begin_seq > 0 && begin_seq != UINT64_MAX) {
        atomic_store(&cli->local_expected_seq, begin_seq);
    }

    uint16_t slen = (uint16_t)cmn_strlen(stream_name);
    uint8_t clen = (uint8_t)cmn_strlen(cli->consumer_name);
    uint8_t glen = (uint8_t)(group_name ? cmn_strlen(group_name) : 0);
    size_t blen = 2 + slen + 12 + 1 + clen + 1 + glen;
    uint8_t *buf = cmn_alloc(blen);
    uint16_t slen_be = htobe16(slen);
    uint64_t b_be = htobe64(begin_seq);
    uint32_t st_be = htobe32(stats_interval_ms);
    cmn_memcpy(buf, &slen_be, 2);
    cmn_memcpy(buf + 2, stream_name, slen);
    cmn_memcpy(buf + 2 + slen, &b_be, 8);
    cmn_memcpy(buf + 2 + slen + 8, &st_be, 4);
    buf[2 + slen + 12] = clen;
    if (clen) cmn_memcpy(buf + 2 + slen + 13, cli->consumer_name, clen);
    buf[2 + slen + 13 + clen] = glen;
    if (glen) cmn_memcpy(buf + 2 + slen + 14 + clen, group_name, glen);

    uint64_t rid = atomic_fetch_add(&cli->next_req_id, 1);
    pthread_mutex_lock(&cli->sync_lock);
    cli->sync_done = false;
    cli->sync_req_id = rid;
    pthread_mutex_unlock(&cli->sync_lock);

    mb_frame_header_t hdr = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_SUB_REQ, .flags = FLAG_HIGH_PRIO,
        .status = 0, .req_id = rid, .body_len = blen
    };
    send_all_frame(cli, &hdr, buf);
    cmn_free(buf);

    pthread_mutex_lock(&cli->sync_lock);
    while (!cli->sync_done) pthread_cond_wait(&cli->sync_cond, &cli->sync_lock);
    mb_status_t st = (mb_status_t)cli->sync_hdr.status;
    if (st == STATUS_OK && cli->sync_hdr.body_len >= 24) {
        uint64_t cur_be;
        cmn_memcpy(&cur_be, cli->sync_body + 8, 8);
        atomic_store(&cli->local_expected_seq, be64toh(cur_be));
    }
    pthread_mutex_unlock(&cli->sync_lock);
    return (st == STATUS_OK) ? 0 : -1;
}

mb_status_t mb_client_ack(mb_client_t *cli, const char *stream_name,
                          const char *consumer_name, uint64_t seq) {
    send_ack_nack(cli, OP_ACK_REQ, stream_name, consumer_name, seq);
    return STATUS_OK;
}

mb_status_t mb_client_nack(mb_client_t *cli, const char *stream_name,
                           const char *consumer_name, uint64_t seq) {
    send_ack_nack(cli, OP_NACK_REQ, stream_name, consumer_name, seq);
    return STATUS_OK;
}

mb_status_t mb_client_delete_stream(mb_client_t *cli, const char *stream_name) {
    uint16_t slen = (uint16_t)cmn_strlen(stream_name);
    size_t blen = 2 + slen;
    uint8_t *buf = cmn_alloc(blen);
    uint16_t slen_be = htobe16(slen);
    cmn_memcpy(buf, &slen_be, 2);
    cmn_memcpy(buf + 2, stream_name, slen);
    uint64_t rid = atomic_fetch_add(&cli->next_req_id, 1);
    pthread_mutex_lock(&cli->sync_lock);
    cli->sync_done = false;
    cli->sync_req_id = rid;
    pthread_mutex_unlock(&cli->sync_lock);
    mb_frame_header_t hdr = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_DELETE_STREAM_REQ, .flags = FLAG_HIGH_PRIO,
        .status = 0, .req_id = rid, .body_len = blen
    };
    send_all_frame(cli, &hdr, buf);
    cmn_free(buf);
    pthread_mutex_lock(&cli->sync_lock);
    while (!cli->sync_done) pthread_cond_wait(&cli->sync_cond, &cli->sync_lock);
    mb_status_t st = (mb_status_t)cli->sync_hdr.status;
    pthread_mutex_unlock(&cli->sync_lock);
    return st;
}

uint64_t mb_client_expected_seq(const mb_client_t *cli) {
    return atomic_load_explicit(&cli->local_expected_seq, memory_order_acquire);
}

mb_cons_state_t mb_client_state(const mb_client_t *cli) {
    return (mb_cons_state_t)atomic_load_explicit(&cli->state, memory_order_acquire);
}
