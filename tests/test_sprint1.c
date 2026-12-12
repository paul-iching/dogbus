#include "mb_protocol.h"
#include "mb_stream.h"
#include "mb_crc32.h"
#include <assert.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define S1_PRODUCERS 8
#define S1_MSGS_EACH 5000
#define S1_CONSUMERS 50

static mb_stream_t *g_stream;

static void test_protocol_fragmentation(void) {
    uint8_t wire[512];
    const char *msg1 = "hello-msgbus";
    const char *msg2 = "second-frame-payload";

    mb_frame_header_t h1 = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_PUB_REQ, .flags = FLAG_HIGH_PRIO,
        .status = 0, .req_id = 1001, .body_len = strlen(msg1)
    };
    mb_frame_header_t h2 = {
        .magic = MB_PROTO_MAGIC, .version = MB_PROTO_VERSION,
        .opcode = OP_PUSH_MSG, .flags = 0,
        .status = STATUS_OK, .req_id = 0, .body_len = strlen(msg2)
    };

    mb_encode_header(wire, &h1);
    memcpy(wire + MB_FRAME_HEADER_SIZE, msg1, strlen(msg1));
    size_t f1_len = MB_FRAME_HEADER_SIZE + strlen(msg1);

    mb_encode_header(wire + f1_len, &h2);
    memcpy(wire + f1_len + MB_FRAME_HEADER_SIZE, msg2, strlen(msg2));
    size_t total_len = f1_len + MB_FRAME_HEADER_SIZE + strlen(msg2);

    mb_frame_parser_t parser;
    mb_parser_init(&parser);

    size_t consumed = 0;
    mb_frame_header_t out_h;
    const uint8_t *out_body = NULL;
    assert(mb_parser_feed(&parser, wire, 10, &consumed, &out_h, &out_body) == 0);
    assert(mb_parser_feed(&parser, wire, total_len, &consumed, &out_h, &out_body) == 1);
    assert(out_h.req_id == 1001 && memcmp(out_body, msg1, strlen(msg1)) == 0);
    assert(mb_parser_feed(&parser, wire + consumed, total_len - consumed, &consumed, &out_h, &out_body) == 1);
    assert(out_h.opcode == OP_PUSH_MSG && memcmp(out_body, msg2, strlen(msg2)) == 0);
}

static void *prod_thread(void *arg) {
    uint8_t tid = (uint8_t)(uintptr_t)arg;
    uint8_t uuid[16] = {0};
    uuid[0] = tid;
    char payload[128];

    for (uint32_t i = 1; i <= S1_MSGS_EACH; i++) {
        memcpy(uuid + 8, &i, sizeof(i));
        int len = snprintf(payload, sizeof(payload), "producer-%u-seq-%u", tid, i);
        uint64_t assigned = 0;
        assert(mb_stream_append_loose(g_stream, uuid, 1700000000ULL + i,
                                      payload, (uint32_t)len, &assigned) == STATUS_OK);
    }
    return NULL;
}

static void *cons_thread(void *arg) {
    uint64_t cid = (uint64_t)(uintptr_t)arg;
    uint64_t start_seq = (cid % 2 == 0) ? 1 : 10001;
    mb_status_t st;
    mb_sub_cursor_t *cur = mb_stream_subscribe(g_stream, cid, start_seq, &st);
    assert(cur != NULL && st == STATUS_OK);

    uint64_t expected = start_seq;
    const uint64_t target_end = S1_PRODUCERS * S1_MSGS_EACH;
    mb_msg_record_t rec_hdr;
    char buf[256];

    while (expected <= target_end) {
        if (mb_stream_poll_next(g_stream, cur, &rec_hdr, buf, sizeof(buf)) == 1) {
            assert(rec_hdr.seq == expected);
            assert(mb_crc32_compute(0, buf, rec_hdr.payload_len) == rec_hdr.crc32);
            expected++;
        } else {
            mb_cpu_relax();
        }
    }
    mb_stream_unsubscribe(g_stream, cid);
    return NULL;
}

int main(void) {
    mb_crc32_init();
    test_protocol_fragmentation();

    g_stream = mb_stream_create("orders.events", STREAM_MODE_LOOSE);
    pthread_t prods[S1_PRODUCERS], cons[S1_CONSUMERS];
    for (uintptr_t i = 0; i < S1_CONSUMERS; i++) pthread_create(&cons[i], NULL, cons_thread, (void *)(i + 1));
    for (uintptr_t i = 0; i < S1_PRODUCERS; i++) pthread_create(&prods[i], NULL, prod_thread, (void *)(i + 1));

    for (int i = 0; i < S1_PRODUCERS; i++) pthread_join(prods[i], NULL);
    for (int i = 0; i < S1_CONSUMERS; i++) pthread_join(cons[i], NULL);

    assert(atomic_load(&g_stream->max_seq) == S1_PRODUCERS * S1_MSGS_EACH);
    mb_stream_destroy(g_stream);
    printf("[PASS] Sprint 1 protocol & multicast stream verified\n");
    return 0;
}
