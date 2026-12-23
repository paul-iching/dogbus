#include "mb_protocol.h"
#include "cmn_base.h"
#include "cmn_sock.h"
#include <netinet/tcp.h>

#define PROM_BUF_SIZE 32768

typedef struct {
    const char *bus_host;
    int         bus_port;
    int         listen_port;
    int         scrape_interval_ms;

    pthread_rwlock_t lock;
    char             prom_payload[PROM_BUF_SIZE];
    size_t           prom_len;
} exporter_ctx_t;

static volatile sig_atomic_t g_stop = 0;

static void on_sig(int sig) { (void)sig; g_stop = 1; }
static uint32_t get_be32(const uint8_t *p) { uint32_t v; cmn_memcpy(&v, p, 4); return be32toh(v); }
static uint64_t get_be64(const uint8_t *p) { uint64_t v; cmn_memcpy(&v, p, 8); return be64toh(v); }

static int dial_msgbus(const char *host, int port) {
    char port_str[16];
    cmn_snprintf(port_str, sizeof(port_str), "%d", port);

    struct addrinfo hints, *res = NULL, *rp = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family   = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    if (getaddrinfo(host, port_str, &hints, &res) != 0) return -1;

    int fd = -1;
    for (rp = res; rp != NULL; rp = rp->ai_next) {
        fd = socket(rp->ai_family, rp->ai_socktype, rp->ai_protocol);
        if (fd < 0) continue;

        int one = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        struct timeval tv = { .tv_sec = 2, .tv_usec = 0 };
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

        if (connect(fd, rp->ai_addr, rp->ai_addrlen) == 0) {
            const char *tok = getenv("MSGBUS_ADMIN_TOKEN");
            if (!tok || !tok[0]) tok = getenv("MSGBUS_AUTH_TOKEN");
            if (!tok) tok = "";
            size_t tlen = strlen(tok);
            mb_frame_header_t ah = {
                .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
                .opcode = OP_AUTH_REQ, .flags = FLAG_HIGH_PRIO,
                .status = 0, .req_id = 1, .body_len = tlen
            };
            uint8_t wire[MB_FRAME_HEADER_SIZE];
            mb_encode_header(wire, &ah);
            uint8_t rh[MB_FRAME_HEADER_SIZE];
            mb_frame_header_t resp;
            if (send(fd, wire, MB_FRAME_HEADER_SIZE, 0) != MB_FRAME_HEADER_SIZE ||
                (tlen > 0 && send(fd, tok, tlen, 0) != (ssize_t)tlen) ||
                recv(fd, rh, MB_FRAME_HEADER_SIZE, MSG_WAITALL) != MB_FRAME_HEADER_SIZE ||
                mb_decode_header(rh, &resp) != 0 || resp.status != STATUS_OK) {
                close(fd);
                fd = -1;
                continue;
            }
            break;
        }
        close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    return fd;
}

static void render_down_metrics(exporter_ctx_t *ctx) {
    pthread_rwlock_wrlock(&ctx->lock);
    ctx->prom_len = (size_t)cmn_snprintf(
        ctx->prom_payload, PROM_BUF_SIZE,
        "# HELP msgbus_up Whether the target msgbusd instance is reachable (1 = up, 0 = down).\n"
        "# TYPE msgbus_up gauge\n"
        "msgbus_up 0\n");
    pthread_rwlock_unlock(&ctx->lock);
}

static int fetch_and_render_metrics(exporter_ctx_t *ctx, int *bus_fd, uint64_t *req_seq) {
    if (*bus_fd < 0) {
        *bus_fd = dial_msgbus(ctx->bus_host, ctx->bus_port);
        if (*bus_fd < 0) {
            render_down_metrics(ctx);
            return -1;
        }
    }

    uint8_t req_body[4] = { 0x05, 0x00, 0x00, 0x00 };
    mb_frame_header_t req_hdr = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_ADMIN_METRICS_REQ, .flags = FLAG_HIGH_PRIO,
        .status = 0, .req_id = ++(*req_seq), .body_len = sizeof(req_body)
    };
    uint8_t wire[MB_FRAME_HEADER_SIZE + sizeof(req_body)];
    mb_encode_header(wire, &req_hdr);
    cmn_memcpy(wire + MB_FRAME_HEADER_SIZE, req_body, sizeof(req_body));

    if (send(*bus_fd, wire, sizeof(wire), MSG_NOSIGNAL) != sizeof(wire)) {
        close(*bus_fd);
        *bus_fd = -1;
        render_down_metrics(ctx);
        return -1;
    }

    uint8_t rhdr_buf[MB_FRAME_HEADER_SIZE];
    if (recv(*bus_fd, rhdr_buf, MB_FRAME_HEADER_SIZE, MSG_WAITALL) != MB_FRAME_HEADER_SIZE) {
        close(*bus_fd);
        *bus_fd = -1;
        render_down_metrics(ctx);
        return -1;
    }

    mb_frame_header_t rhdr;
    if (mb_decode_header(rhdr_buf, &rhdr) != 0 ||
        rhdr.opcode != OP_ADMIN_METRICS_RESP ||
        rhdr.status != STATUS_OK ||
        rhdr.body_len < 16) {
        close(*bus_fd);
        *bus_fd = -1;
        render_down_metrics(ctx);
        return -1;
    }

    uint8_t *body = cmn_alloc((size_t)rhdr.body_len);
    if (!body) return -1;
    if (recv(*bus_fd, body, (size_t)rhdr.body_len, MSG_WAITALL) != (ssize_t)rhdr.body_len) {
        cmn_free(body);
        close(*bus_fd);
        *bus_fd = -1;
        render_down_metrics(ctx);
        return -1;
    }

    uint32_t uptime_sec  = get_be32(body + 8);
    uint8_t  bp_level    = body[12];
    uint8_t  section_cnt = body[13];

    char tmp[PROM_BUF_SIZE];
    size_t off = 0;

    off += (size_t)cmn_snprintf(
        tmp + off, PROM_BUF_SIZE - off,
        "# HELP msgbus_up Whether the target msgbusd instance is reachable.\n"
        "# TYPE msgbus_up gauge\n"
        "msgbus_up 1\n"
        "# HELP msgbus_uptime_seconds Daemon uptime in seconds.\n"
        "# TYPE msgbus_uptime_seconds counter\n"
        "msgbus_uptime_seconds %u\n"
        "# HELP msgbus_backpressure_level Global backpressure state (0=normal, 1=yellow, 2=red).\n"
        "# TYPE msgbus_backpressure_level gauge\n"
        "msgbus_backpressure_level %u\n",
        uptime_sec, bp_level);

    size_t pos = 16;
    for (uint8_t i = 0; i < section_cnt && pos + 4 <= rhdr.body_len; i++) {
        uint8_t  stype = body[pos];
        uint16_t slen  = (uint16_t)((body[pos + 2] << 8) | body[pos + 3]);
        pos += 4;
        if (pos + slen > rhdr.body_len) break;

        if (stype == 0x01 && slen >= 72) {
            const uint8_t *s = body + pos;
            off += (size_t)cmn_snprintf(
                tmp + off, PROM_BUF_SIZE - off,
                "# HELP msgbus_memory_limit_bytes Configured memory limit in bytes.\n"
                "# TYPE msgbus_memory_limit_bytes gauge\n"
                "msgbus_memory_limit_bytes %llu\n"
                "# HELP msgbus_memory_rss_bytes Current process resident set size in bytes.\n"
                "# TYPE msgbus_memory_rss_bytes gauge\n"
                "msgbus_memory_rss_bytes %llu\n"
                "# HELP msgbus_disk_free_bytes Available disk space in data directory.\n"
                "# TYPE msgbus_disk_free_bytes gauge\n"
                "msgbus_disk_free_bytes %llu\n"
                "# HELP msgbus_wal_flushed_lsn Latest fdatasync-committed WAL LSN.\n"
                "# TYPE msgbus_wal_flushed_lsn counter\n"
                "msgbus_wal_flushed_lsn %llu\n"
                "# HELP msgbus_active_sessions Active connected sessions by role.\n"
                "# TYPE msgbus_active_sessions gauge\n"
                "msgbus_active_sessions{role=\"producer\"} %u\n"
                "msgbus_active_sessions{role=\"consumer\"} %u\n"
                "# HELP msgbus_session_timeout_kicked_total Total sessions evicted on heartbeat timeout.\n"
                "# TYPE msgbus_session_timeout_kicked_total counter\n"
                "msgbus_session_timeout_kicked_total %llu\n"
                "# HELP msgbus_messages_published_total Total accepted publish operations.\n"
                "# TYPE msgbus_messages_published_total counter\n"
                "msgbus_messages_published_total %llu\n"
                "# HELP msgbus_messages_overwritten_total Total in-place UUID overwrites within 5m window.\n"
                "# TYPE msgbus_messages_overwritten_total counter\n"
                "msgbus_messages_overwritten_total %llu\n"
                "# HELP msgbus_messages_pushed_total Total real-time Push frames dispatched.\n"
                "# TYPE msgbus_messages_pushed_total counter\n"
                "msgbus_messages_pushed_total %llu\n",
                (unsigned long long)get_be64(s + 0), (unsigned long long)get_be64(s + 8),
                (unsigned long long)get_be64(s + 16), (unsigned long long)get_be64(s + 24),
                get_be32(s + 32), get_be32(s + 36), (unsigned long long)get_be64(s + 40),
                (unsigned long long)get_be64(s + 48), (unsigned long long)get_be64(s + 56),
                (unsigned long long)get_be64(s + 64));
        }
        pos += slen;
    }

    cmn_free(body);

    pthread_rwlock_wrlock(&ctx->lock);
    cmn_memcpy(ctx->prom_payload, tmp, off);
    ctx->prom_payload[off] = '\0';
    ctx->prom_len = off;
    pthread_rwlock_unlock(&ctx->lock);
    return 0;
}

static void *scraper_thread(void *arg) {
    exporter_ctx_t *ctx = (exporter_ctx_t *)arg;
    int bus_fd = -1;
    uint64_t req_seq = 0;

    while (!g_stop) {
        fetch_and_render_metrics(ctx, &bus_fd, &req_seq);
        usleep((useconds_t)ctx->scrape_interval_ms * 1000U);
    }

    if (bus_fd >= 0) close(bus_fd);
    return NULL;
}

static void serve_http_client(exporter_ctx_t *ctx, int cfd) {
    char req_buf[1024];
    ssize_t n = recv(cfd, req_buf, sizeof(req_buf) - 1, 0);
    if (n <= 0) {
        close(cfd);
        return;
    }
    req_buf[n] = '\0';

    if (cmn_strncmp(req_buf, "GET /metrics", 12) == 0 || cmn_strncmp(req_buf, "GET / ", 6) == 0) {
        pthread_rwlock_rdlock(&ctx->lock);
        char hdr[256];
        int hlen = cmn_snprintf(hdr, sizeof(hdr),
                            "HTTP/1.1 200 OK\r\n"
                            "Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n"
                            "Content-Length: %zu\r\n"
                            "Connection: close\r\n\r\n",
                            ctx->prom_len);
        ssize_t u1 = send(cfd, hdr, (size_t)hlen, MSG_NOSIGNAL);
        ssize_t u2 = send(cfd, ctx->prom_payload, ctx->prom_len, MSG_NOSIGNAL);
        (void)u1;
        (void)u2;
        pthread_rwlock_unlock(&ctx->lock);
    } else {
        const char *not_found =
            "HTTP/1.1 404 Not Found\r\nContent-Length: 9\r\nConnection: close\r\n\r\nNot Found";
        ssize_t u = send(cfd, not_found, cmn_strlen(not_found), MSG_NOSIGNAL);
        (void)u;
    }
    close(cfd);
}

int main(int argc, char **argv) {
    exporter_ctx_t ctx;
    memset(&ctx, 0, sizeof(ctx));
    ctx.bus_host           = (argc > 1) ? argv[1] : "127.0.0.1";
    ctx.bus_port           = (argc > 2) ? atoi(argv[2]) : 9092;
    ctx.listen_port        = (argc > 3) ? atoi(argv[3]) : 9105;
    ctx.scrape_interval_ms = (argc > 4) ? atoi(argv[4]) : 1000;
    pthread_rwlock_init(&ctx.lock, NULL);
    render_down_metrics(&ctx);

    signal(SIGINT, on_sig);
    signal(SIGTERM, on_sig);

    pthread_t scrape_tid;
    pthread_create(&scrape_tid, NULL, scraper_thread, &ctx);

    int srv_fd = socket(AF_INET, SOCK_STREAM, 0);
    sock_set_reuseaddr(srv_fd);

    struct sockaddr_in addr = {
        .sin_family = AF_INET,
        .sin_addr.s_addr = INADDR_ANY,
        .sin_port = htons((uint16_t)ctx.listen_port)
    };
    if (bind(srv_fd, (struct sockaddr *)&addr, sizeof(addr)) != 0 || listen(srv_fd, 128) != 0) {
        perror("exporter bind/listen failed");
        return 1;
    }

    printf("[EXPORTER] Serving Prometheus metrics on http://0.0.0.0:%d/metrics (target=%s:%d)\n",
           ctx.listen_port, ctx.bus_host, ctx.bus_port);

    while (!g_stop) {
        struct sockaddr_in cli;
        socklen_t clen = sizeof(cli);
        int cfd = accept(srv_fd, (struct sockaddr *)&cli, &clen);
        if (cfd < 0) {
            if (errno == EINTR) continue;
            break;
        }
        serve_http_client(&ctx, cfd);
    }

    close(srv_fd);
    pthread_join(scrape_tid, NULL);
    pthread_rwlock_destroy(&ctx.lock);
    return 0;
}
