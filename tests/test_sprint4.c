#include "mb_recovery.h"
#include "mb_crc32.h"
#include <assert.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int main(void) {
    mb_crc32_init();
    const char *dir = "/tmp/mb_s4_crash";
    int u1 = system("rm -rf /tmp/mb_s4_crash");
    (void)u1;

    uint64_t T = 1700010000ULL;
    uint8_t u_id1[16] = {0xAA, 1};
    uint8_t u_id2[16] = {0xAA, 2};

    {
        mb_wal_t *wal = mb_wal_open(dir, 65536);
        uint64_t lsn = 0;
        mb_wal_append(wal, WAL_REC_APPEND, "default", 1, u_id1, T, "v1-old", 6, &lsn);
        mb_wal_append(wal, WAL_REC_APPEND, "default", 2, u_id2, T, "msg-2", 5, &lsn);
        mb_wal_append(wal, WAL_REC_OVERWRITE, "default", 1, u_id1, T + 30, "v2-overwritten", 14, &lsn);
        mb_wal_flush(wal);
        mb_wal_close(wal);

        int fd = open("/tmp/mb_s4_crash/wal_000001.log", O_WRONLY | O_APPEND);
        const char garbage[19] = "TORN_WRITE_CORRUPT!";
        ssize_t unused = write(fd, garbage, sizeof(garbage));
        (void)unused;
        close(fd);
    }

    mb_stream_t *s = mb_stream_create("default", STREAM_MODE_STRICT);
    mb_dedup_table_t *dedup = mb_dedup_create(1024);
    mb_cold_store_t *cs = mb_cold_open(dir, "default");

    mb_recovery_stats_t stats;
    assert(mb_recover_engine(dir, "default", s, cs, dedup, T + 60, &stats) == 0);
    assert(stats.torn_write_truncated == true);
    assert(stats.wal_replayed_appends == 2);
    assert(stats.wal_replayed_overwrites == 1);
    assert(stats.dedup_rebuilt_entries == 2);
    assert(stats.final_max_seq == 2);

    uint8_t buf[1024];
    mb_pull_result_t pres;
    mb_stream_pull_range(s, 1, 2, 1024, 10, buf, sizeof(buf), &pres);
    assert(pres.status == STATUS_OK && pres.msg_count == 2);
    mb_msg_record_t *r1 = (mb_msg_record_t *)buf;
    assert(r1->seq == 1 && r1->payload_len == 14);
    assert(memcmp(r1->payload, "v2-overwritten", 14) == 0);

    mb_pub_result_t pub_res;
    mb_stream_publish(s, dedup, u_id1, T + 70, 1, T + 70, "v3-after-reboot", 15, &pub_res);
    assert(pub_res.status == STATUS_OK && pub_res.is_overwrite && pub_res.assigned_seq == 1);

    mb_cold_close(cs);
    mb_stream_destroy(s);
    mb_dedup_destroy(dedup);
    int u2 = system("rm -rf /tmp/mb_s4_crash");
    (void)u2;

    printf("[PASS] Sprint 4 crash recovery, torn-write truncation & 1h dedup rebuild verified\n");
    return 0;
}
