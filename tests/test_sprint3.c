#include "mb_manager.h"
#include "mb_wal.h"
#include "mb_cold.h"
#include "mb_crc32.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int main(void) {
    mb_crc32_init();
    int u1 = system("rm -rf /tmp/mb_s3_test");
    (void)u1;

    mb_wal_t *wal = mb_wal_open("/tmp/mb_s3_test", 65536);
    mb_dedup_table_t *dedup = mb_dedup_create(1024);
    mb_rate_limiter_t limiter;
    mb_limiter_init(&limiter, 10U * 1024U * 1024U, 2U * 1024U * 1024U);

    mb_stream_t *s = mb_stream_create("cold.orders", STREAM_MODE_LOOSE);
    mb_cold_store_t *cs = mb_cold_open("/tmp/mb_s3_test", "cold.orders");

    uint64_t old_tm = 1700000000ULL;
    uint64_t now_tm = old_tm + 400;
    char big_payload[2048];
    memset(big_payload, 'A', sizeof(big_payload));

    for (uint32_t i = 1; i <= 80; i++) {
        uint8_t uuid[16] = {0};
        memcpy(uuid, &i, sizeof(i));
        uint64_t seq = 0, lsn = 0;
        mb_stream_append_loose(s, uuid, old_tm, big_payload, sizeof(big_payload), &seq);
        mb_wal_append(wal, WAL_REC_APPEND, "cold.orders", seq, uuid, old_tm,
                      big_payload, sizeof(big_payload), &lsn);
    }
    assert(mb_wal_flush(wal) == 0 && mb_wal_flushed_lsn(wal) == 80);

    size_t moved = mb_cold_reconcile_stream(cs, s, now_tm);
    assert(moved > 0 && mb_cold_disk_bytes(cs) > 0);

    for (uint32_t i = 81; i <= 90; i++) {
        uint8_t uuid[16] = {0};
        memcpy(uuid, &i, sizeof(i));
        uint64_t seq = 0;
        mb_stream_append_loose(s, uuid, now_tm, "hot-msg", 7, &seq);
    }

    uint8_t *pull_buf = malloc(512 * 1024);
    mb_pull_result_t pres;
    uint32_t retry_ms = 0;
    mb_cold_hot_pull_range(cs, s, &limiter, 1, 90, 512 * 1024, 200,
                           pull_buf, 512 * 1024, &pres, &retry_ms);
    assert(pres.status == STATUS_OK && pres.msg_count == 90);
    free(pull_buf);

    mb_manager_cfg_t mcfg = {
        .mem_limit_bytes       = 1024ULL * 1024ULL * 1024ULL,
        .disk_min_free_bytes   = 1024ULL * 1024ULL,
        .session_timeout_ms    = 250,
        .wal_flush_interval_ms = 100,
        .cold_read_rate_bps    = 10U * 1024U * 1024U
    };
    mb_server_manager_t *mgr = mb_manager_create(&mcfg, wal, dedup, &limiter);
    mb_manager_register_stream(mgr, s, cs, 0);
    assert(mb_manager_start(mgr) == 0);

    mb_manager_session_add(mgr, 1001, SESSION_ROLE_CONSUMER, NULL);
    mb_manager_inc_pub(mgr, false);
    mb_manager_inc_pub(mgr, true);

    usleep(1300 * 1000);
    uint8_t metric_pkt[256];
    size_t mlen = mb_manager_encode_metrics(mgr, 0x01, NULL, metric_pkt, sizeof(metric_pkt));
    assert(mlen == 16 + 4 + 72);
    assert(mb_manager_allow_write(mgr) == true);

    mb_manager_stop(mgr);
    mb_manager_destroy(mgr);
    mb_cold_close(cs);
    mb_stream_destroy(s);
    mb_dedup_destroy(dedup);
    mb_wal_close(wal);
    int u2 = system("rm -rf /tmp/mb_s3_test");
    (void)u2;

    printf("[PASS] Sprint 3 WAL flush, 5m hot-to-cold reconcile & Server Manager verified\n");
    return 0;
}
