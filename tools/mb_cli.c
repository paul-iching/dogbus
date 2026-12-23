#include "mb_protocol.h"
#include "cmn_base.h"

static uint32_t get_be32(const uint8_t *p) { uint32_t v; cmn_memcpy(&v, p, 4); return be32toh(v); }
static uint64_t get_be64(const uint8_t *p) { uint64_t v; cmn_memcpy(&v, p, 8); return be64toh(v); }

static int connect_server(const char *host, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    struct sockaddr_in addr = { .sin_family = AF_INET, .sin_port = htons((uint16_t)port) };
    inet_pton(AF_INET, host, &addr.sin_addr);
    if (connect(fd, (struct sockaddr *)&addr, sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }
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
    if (send(fd, wire, MB_FRAME_HEADER_SIZE, 0) != MB_FRAME_HEADER_SIZE ||
        (tlen > 0 && send(fd, tok, tlen, 0) != (ssize_t)tlen)) {
        close(fd);
        return -1;
    }
    uint8_t rh[MB_FRAME_HEADER_SIZE];
    if (recv(fd, rh, MB_FRAME_HEADER_SIZE, MSG_WAITALL) != MB_FRAME_HEADER_SIZE) {
        close(fd);
        return -1;
    }
    mb_frame_header_t resp;
    if (mb_decode_header(rh, &resp) != 0 || resp.status != STATUS_OK) {
        close(fd);
        return -1;
    }
    return fd;
}

static int cmd_create_stream(int fd, const char *sname, const char *mode_str,
                             uint64_t max_cold_mb, bool if_not_exists) {
    uint8_t mode = (strcmp(mode_str, "strict") == 0) ? 1 : 0;
    uint16_t slen = (uint16_t)cmn_strlen(sname);
    size_t blen = 2 + slen + 10;
    uint8_t *body = cmn_alloc(blen);

    uint16_t slen_be = htobe16(slen);
    uint64_t cap_be  = htobe64(max_cold_mb * 1024ULL * 1024ULL);
    cmn_memcpy(body, &slen_be, 2);
    cmn_memcpy(body + 2, sname, slen);
    body[2 + slen]     = mode;
    body[2 + slen + 1] = if_not_exists ? 0x01 : 0x00;
    cmn_memcpy(body + 2 + slen + 2, &cap_be, 8);

    mb_frame_header_t req_hdr = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_CREATE_STREAM_REQ, .flags = FLAG_HIGH_PRIO,
        .status = 0, .req_id = 100, .body_len = blen
    };
    uint8_t hbuf[MB_FRAME_HEADER_SIZE];
    mb_encode_header(hbuf, &req_hdr);

    if (send(fd, hbuf, MB_FRAME_HEADER_SIZE, 0) != MB_FRAME_HEADER_SIZE ||
        send(fd, body, blen, 0) != (ssize_t)blen) {
        cmn_free(body);
        return -1;
    }
    cmn_free(body);

    uint8_t rhdr_buf[MB_FRAME_HEADER_SIZE];
    if (recv(fd, rhdr_buf, MB_FRAME_HEADER_SIZE, MSG_WAITALL) != MB_FRAME_HEADER_SIZE) return -1;
    mb_frame_header_t rhdr;
    if (mb_decode_header(rhdr_buf, &rhdr) != 0) return -1;

    uint8_t resp[28] = {0};
    if (rhdr.body_len >= 28 && recv(fd, resp, 28, MSG_WAITALL) != 28) return -1;

    if (rhdr.status == STATUS_OK) {
        printf("[OK] Stream '%s' ready (mode=%s, created=%u, min_seq=%llu, max_seq=%llu, max_cold=%llu MB)\n",
               sname, resp[0] == 1 ? "STRICT" : "LOOSE", resp[1],
               (unsigned long long)get_be64(resp + 4),
               (unsigned long long)get_be64(resp + 12),
               (unsigned long long)(get_be64(resp + 20) / (1024ULL * 1024ULL)));
        return 0;
    } else if (rhdr.status == ERR_STREAM_EXISTS) {
        fprintf(stderr, "[ERROR] Stream '%s' already exists (ERR_STREAM_EXISTS)\n", sname);
        return 1;
    } else {
        fprintf(stderr, "[ERROR] Create stream failed with status=0x%04x\n", rhdr.status);
        return 1;
    }
}

static int cmd_metrics(int fd) {
    uint8_t req_body[4] = { 0x01, 0x00, 0x00, 0x00 };
    mb_frame_header_t req_hdr = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_ADMIN_METRICS_REQ, .flags = FLAG_HIGH_PRIO,
        .status = 0, .req_id = 1, .body_len = sizeof(req_body)
    };
    uint8_t wire[MB_FRAME_HEADER_SIZE + sizeof(req_body)];
    mb_encode_header(wire, &req_hdr);
    cmn_memcpy(wire + MB_FRAME_HEADER_SIZE, req_body, sizeof(req_body));

    if (send(fd, wire, sizeof(wire), 0) != sizeof(wire)) return -1;

    uint8_t rhdr_buf[MB_FRAME_HEADER_SIZE];
    if (recv(fd, rhdr_buf, MB_FRAME_HEADER_SIZE, MSG_WAITALL) != MB_FRAME_HEADER_SIZE) return -1;
    mb_frame_header_t rhdr;
    if (mb_decode_header(rhdr_buf, &rhdr) != 0 || rhdr.status != STATUS_OK) return -1;

    uint8_t *body = cmn_alloc((size_t)rhdr.body_len);
    if (recv(fd, body, (size_t)rhdr.body_len, MSG_WAITALL) != (ssize_t)rhdr.body_len) {
        cmn_free(body);
        return -1;
    }

    printf("=== MessageBus Metrics (uptime=%us, backpressure=%u) ===\n",
           get_be32(body + 8), body[12]);
    size_t pos = 16;
    if (body[13] >= 1 && pos + 4 + 72 <= rhdr.body_len) {
        const uint8_t *s = body + pos + 4;
        printf("Memory Limit / RSS : %.2f MB / %.2f MB\n",
               (double)get_be64(s + 0) / 1048576.0, (double)get_be64(s + 8) / 1048576.0);
        printf("Disk Free / WAL LSN: %.2f GB / %llu\n",
               (double)get_be64(s + 16) / 1073741824.0, (unsigned long long)get_be64(s + 24));
        printf("Counters           : Pub=%llu, Overwrite=%llu, Push=%llu\n",
               (unsigned long long)get_be64(s + 48),
               (unsigned long long)get_be64(s + 56),
               (unsigned long long)get_be64(s + 64));
    }
    cmn_free(body);
    return 0;
}

int main(int argc, char **argv) {
    if (argc < 4) {
        fprintf(stderr, "Usage:\n"
                        "  %s create <host> <port> <stream_name> <loose|strict> [max_cold_mb]\n"
                        "  %s create-if-not-exists <host> <port> <stream_name> <loose|strict> [max_cold_mb]\n"
                        "  %s metrics <host> <port>\n",
                argv[0], argv[0], argv[0]);
        return 1;
    }

    const char *cmd  = argv[1];
    const char *host = argv[2];
    int port         = atoi(argv[3]);
    int fd = connect_server(host, port);
    if (fd < 0) {
        perror("connect failed");
        return 1;
    }

    int rc = 1;
    if ((strcmp(cmd, "create") == 0 || strcmp(cmd, "create-if-not-exists") == 0) && argc >= 6) {
        bool ine = (strcmp(cmd, "create-if-not-exists") == 0);
        uint64_t cold_mb = (argc >= 7) ? strtoull(argv[6], NULL, 10) : 0;
        rc = cmd_create_stream(fd, argv[4], argv[5], cold_mb, ine);
    } else if (strcmp(cmd, "metrics") == 0) {
        rc = cmd_metrics(fd);
    }
    close(fd);
    return rc;
}
