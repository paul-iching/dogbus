#include "mb_cold.h"
#include "mb_crc32.h"
#include "mb_dedup.h"
#include "mb_stream.h"
#include "mb_wal.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static void test_strict_gap_does_not_poison_uuid(void) {
    uint64_t T = 1700001000ULL;
    mb_stream_t *s = mb_stream_create("strict.orders", STREAM_MODE_STRICT);
    mb_dedup_table_t *dedup = mb_dedup_create(1024);
    mb_pub_result_t res;

    uint8_t u1[16] = {1};
    uint8_t u_gap[16] = {4};
    mb_stream_publish(s, dedup, u1, T, 1, T, "v1", 2, &res);
    assert(res.status == STATUS_OK && res.assigned_seq == 1);

    mb_stream_publish(s, dedup, u_gap, T, 4, T, "gap", 3, &res);
    assert(res.status == ERR_SEQ_GAP);

    mb_stream_publish(s, dedup, u_gap, T, 2, T, "retry-ok", 8, &res);
    assert(res.status == STATUS_OK && res.assigned_seq == 2 && !res.is_overwrite);

    mb_dedup_destroy(dedup);
    mb_stream_destroy(s);
}

static void test_failed_append_does_not_poison_uuid(void) {
    uint64_t T = 1700002000ULL;
    mb_stream_t *s = mb_stream_create("loose.big", STREAM_MODE_LOOSE);
    mb_dedup_table_t *dedup = mb_dedup_create(1024);
    mb_pub_result_t res;
    uint8_t uuid[16] = {7};
    uint8_t *too_big = malloc(70000);
    assert(too_big);
    memset(too_big, 'Q', 70000);

    mb_stream_publish(s, dedup, uuid, T, 0, T, too_big, 70000, &res);
    assert(res.status == ERR_INTERNAL_IO);

    mb_stream_publish(s, dedup, uuid, T, 0, T, "small", 5, &res);
    assert(res.status == STATUS_OK && res.assigned_seq == 1 && !res.is_overwrite);

    free(too_big);
    mb_dedup_destroy(dedup);
    mb_stream_destroy(s);
}

static void test_wal_append_larger_than_buffer(void) {
    const char *dir = "/tmp/mb_reg_wal";
    int u = system("rm -rf /tmp/mb_reg_wal");
    (void)u;

    mb_wal_t *wal = mb_wal_open(dir, 65536);
    assert(wal);
    uint8_t uuid[16] = {9};
    uint8_t *big = malloc(70000);
    assert(big);
    memset(big, 'Z', 70000);
    uint64_t lsn = 0;
    assert(mb_wal_append(wal, WAL_REC_APPEND, "s", 1, uuid, 1700003000ULL,
                         big, 70000, &lsn) == 0);
    assert(lsn == 1);
    assert(mb_wal_flush(wal) == 0);
    mb_wal_close(wal);
    free(big);

    u = system("rm -rf /tmp/mb_reg_wal");
    (void)u;
}

static void test_cold_retention_keeps_remaining_blocks_readable(void) {
    const char *dir = "/tmp/mb_reg_ret";
    int u = system("rm -rf /tmp/mb_reg_ret");
    (void)u;

    mb_stream_t *s = mb_stream_create("cold.ret", STREAM_MODE_LOOSE);
    mb_cold_store_t *cs = mb_cold_open(dir, "cold.ret");
    assert(s && cs);

    char payload[2048];
    memset(payload, 'A', sizeof(payload));
    uint64_t old_tm = 1700000000ULL;

    for (uint32_t i = 1; i <= 80; i++) {
        uint8_t id[16] = {0};
        memcpy(id, &i, sizeof(i));
        uint64_t seq = 0;
        assert(mb_stream_append_loose(s, id, old_tm, payload, sizeof(payload), &seq) == STATUS_OK);
    }
    assert(mb_cold_reconcile_stream(cs, s, old_tm + 400) > 0);

    for (uint32_t i = 81; i <= 120; i++) {
        uint8_t id[16] = {0};
        memcpy(id, &i, sizeof(i));
        uint64_t seq = 0;
        assert(mb_stream_append_loose(s, id, old_tm, payload, sizeof(payload), &seq) == STATUS_OK);
    }
    assert(mb_cold_reconcile_stream(cs, s, old_tm + 400) > 0);
    assert(mb_cold_block_count(cs) >= 2);

    uint64_t new_min = mb_cold_enforce_retention(cs, s, 80 * 1024);
    assert(new_min > 1);
    assert(atomic_load(&s->min_seq) == new_min);

    for (uint32_t i = 121; i <= 140; i++) {
        uint8_t id[16] = {0};
        memcpy(id, &i, sizeof(i));
        uint64_t seq = 0;
        assert(mb_stream_append_loose(s, id, old_tm, payload, sizeof(payload), &seq) == STATUS_OK);
    }
    assert(mb_cold_reconcile_stream(cs, s, old_tm + 400) > 0);

    uint8_t *pull_buf = malloc(512 * 1024);
    assert(pull_buf);
    mb_pull_result_t pres;
    uint32_t retry_ms = 0;
    mb_rate_limiter_t limiter;
    mb_limiter_init(&limiter, 100U * 1024U * 1024U, 16U * 1024U * 1024U);
    mb_cold_hot_pull_range(cs, s, &limiter, new_min, 140, 512 * 1024, 500,
                           pull_buf, 512 * 1024, &pres, &retry_ms);
    assert(pres.status == STATUS_OK);
    assert(pres.msg_count == (uint32_t)(140 - new_min + 1));
    mb_msg_record_t *first = (mb_msg_record_t *)pull_buf;
    assert(first->seq == new_min);
    assert(first->payload[0] == 'A');

    free(pull_buf);
    mb_cold_close(cs);
    mb_stream_destroy(s);
    u = system("rm -rf /tmp/mb_reg_ret");
    (void)u;
}

int main(void) {
    mb_crc32_init();
    test_strict_gap_does_not_poison_uuid();
    test_failed_append_does_not_poison_uuid();
    test_wal_append_larger_than_buffer();
    test_cold_retention_keeps_remaining_blocks_readable();
    printf("[PASS] Regression tests for dedup rollback, WAL sizing, cold retention, aligned frames\n");
    return 0;
}
