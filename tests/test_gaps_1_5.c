#include "mb_client.h"
#include "mb_cold.h"
#include "mb_consumer.h"
#include "mb_crc32.h"
#include "mb_dedup.h"
#include "mb_router.h"
#include "mb_stream.h"
#include "mb_wal.h"
#include <assert.h>
#include <stdatomic.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static pid_t start_daemon(const char *port_str, const char *data_dir) {
    pid_t pid = fork();
    if (pid == 0) {
        int nullfd = open("/dev/null", O_RDWR);
        if (nullfd >= 0) {
            dup2(nullfd, STDOUT_FILENO);
            dup2(nullfd, STDERR_FILENO);
        }
        execl("./msgbusd", "msgbusd", port_str, data_dir, "127.0.0.1", NULL);
        perror("execl msgbusd failed");
        exit(1);
    }
    usleep(400 * 1000);
    return pid;
}

static void stop_daemon(pid_t pid) {
    kill(pid, SIGTERM);
    waitpid(pid, NULL, 0);
}

static void test_item1_dedup_and_seq_atomicity(void) {
    uint64_t T = 1700004000ULL;
    mb_stream_t *a = mb_stream_create("stream.a", STREAM_MODE_LOOSE);
    mb_stream_t *b = mb_stream_create("stream.b", STREAM_MODE_LOOSE);
    mb_dedup_table_t *dedup = mb_dedup_create(1024);
    mb_pub_result_t res;
    uint8_t uuid[16] = {0xA1, 1};

    mb_stream_publish(a, dedup, uuid, T, 0, T, "from-a", 6, &res);
    assert(res.status == STATUS_OK && res.assigned_seq == 1 && !res.is_overwrite);

    mb_stream_publish(b, dedup, uuid, T, 0, T, "from-b", 6, &res);
    assert(res.status == STATUS_OK && res.assigned_seq == 1 && !res.is_overwrite);

    mb_stream_publish(a, dedup, uuid, T + 1, 0, T + 1, "from-a-2", 8, &res);
    assert(res.status == STATUS_OK && res.is_overwrite && res.assigned_seq == 1);

    mb_stream_publish(a, dedup, uuid, T + 2, 0, T + 2, "x", 1, &res);
    /* second overwrite still seq 1; assigned seq in dedup matches append */
    assert(res.assigned_seq == 1);

    uint8_t u2[16] = {0xA1, 2};
    mb_stream_publish(a, dedup, u2, T, 0, T, "second", 6, &res);
    assert(res.status == STATUS_OK && res.assigned_seq == 2);

    mb_dedup_destroy(dedup);
    mb_stream_destroy(a);
    mb_stream_destroy(b);
}

static void test_item1_rollback_append(void) {
    uint64_t T = 1700005000ULL;
    mb_stream_t *s = mb_stream_create("rb", STREAM_MODE_LOOSE);
    mb_dedup_table_t *dedup = mb_dedup_create(256);
    mb_pub_result_t res;
    uint8_t uuid[16] = {9};
    mb_stream_publish(s, dedup, uuid, T, 0, T, "keep", 4, &res);
    assert(res.status == STATUS_OK && atomic_load(&s->max_seq) == 1);
    assert(mb_stream_rollback_append(s, 1) == 0);
    assert(atomic_load(&s->max_seq) == 0);
    mb_dedup_remove(dedup, "rb", uuid);
    mb_stream_publish(s, dedup, uuid, T, 0, T, "again", 5, &res);
    assert(res.status == STATUS_OK && res.assigned_seq == 1 && !res.is_overwrite);
    mb_dedup_destroy(dedup);
    mb_stream_destroy(s);
}

static void test_item4_wal_lsn_and_checkpoint(void) {
    const char *dir = "/tmp/mb_gap_wal";
    int u = system("rm -rf /tmp/mb_gap_wal");
    (void)u;
    uint8_t uuid[16] = {3};
    mb_wal_t *wal = mb_wal_open(dir, 65536);
    uint64_t lsn = 0;
    assert(mb_wal_append_durable(wal, WAL_REC_APPEND, "s", 1, uuid, 1, "a", 1, &lsn) == 0);
    assert(lsn == 1);
    assert(mb_wal_append_durable(wal, WAL_REC_APPEND, "s", 2, uuid, 1, "b", 1, &lsn) == 0);
    assert(lsn == 2);
    mb_wal_close(wal);

    wal = mb_wal_open(dir, 65536);
    assert(mb_wal_next_lsn(wal) == 3);
    assert(mb_wal_append_durable(wal, WAL_REC_APPEND, "s", 3, uuid, 1, "c", 1, &lsn) == 0);
    assert(lsn == 3);
    mb_wal_close(wal);
    u = system("rm -rf /tmp/mb_gap_wal");
    (void)u;
}

static bool keep_after_one(const char *stream_name, uint8_t stream_len,
                           uint8_t rec_type, uint64_t seq, void *ctx) {
    (void)stream_name;
    (void)stream_len;
    (void)rec_type;
    (void)ctx;
    return seq > 1;
}

static void test_item4_checkpoint_and_cold_overwrite(void) {
    const char *dir = "/tmp/mb_gap_cold";
    int u = system("rm -rf /tmp/mb_gap_cold");
    (void)u;

    mb_wal_t *wal = mb_wal_open(dir, 65536);
    uint8_t uuid[16] = {4};
    uint64_t lsn = 0;
    mb_wal_append_durable(wal, WAL_REC_APPEND, "cold.s", 1, uuid, 1700000000ULL, "old", 3, &lsn);
    mb_wal_append_durable(wal, WAL_REC_APPEND, "cold.s", 2, uuid, 1700000000ULL, "two", 3, &lsn);

    mb_stream_t *s = mb_stream_create("cold.s", STREAM_MODE_LOOSE);
    mb_cold_store_t *cs = mb_cold_open(dir, "cold.s");
    char pad[2048];
    memset(pad, 'P', sizeof(pad));
    uint64_t seq = 0;
    mb_stream_append_loose(s, uuid, 1700000000ULL, "old", 3, &seq);
    uint8_t u2[16] = {5};
    mb_stream_append_loose(s, u2, 1700000000ULL, "two", 3, &seq);
    for (uint32_t i = 3; i <= 40; i++) {
        uint8_t id[16] = {0};
        memcpy(id, &i, sizeof(i));
        mb_stream_append_loose(s, id, 1700000000ULL, pad, sizeof(pad), &seq);
    }
    assert(mb_cold_reconcile_stream(cs, s, 1700000000ULL + 400) > 0);
    assert(mb_cold_sync(cs) == 0);
    assert(mb_cold_overwrite(cs, 1, uuid, 1700000001ULL, "new", 3) == 0);

    mb_msg_record_t hdr;
    char payload[16] = {0};
    assert(mb_cold_read_seq(cs, 1, &hdr, payload, sizeof(payload)) == 1);
    assert(hdr.payload_len == 3 && memcmp(payload, "new", 3) == 0);

    assert(mb_wal_checkpoint(wal, keep_after_one, NULL) == 0);
    mb_wal_close(wal);

    mb_cold_close(cs);
    mb_stream_destroy(s);
    u = system("rm -rf /tmp/mb_gap_cold");
    (void)u;
}

static void test_item5_retention_compacts_and_default(void) {
    const char *dir = "/tmp/mb_gap_ret";
    int u = system("rm -rf /tmp/mb_gap_ret");
    (void)u;

    mb_stream_t *s = mb_stream_create("ret.s", STREAM_MODE_LOOSE);
    mb_cold_store_t *cs = mb_cold_open(dir, "ret.s");
    char payload[2048];
    memset(payload, 'B', sizeof(payload));
    uint64_t old_tm = 1700000000ULL;
    for (uint32_t i = 1; i <= 80; i++) {
        uint8_t id[16] = {0};
        memcpy(id, &i, sizeof(i));
        uint64_t seq = 0;
        assert(mb_stream_append_loose(s, id, old_tm, payload, sizeof(payload), &seq) == STATUS_OK);
    }
    assert(mb_cold_reconcile_stream(cs, s, old_tm + 400) > 0);
    uint64_t before = mb_cold_disk_bytes(cs);
    assert(before > 80 * 1024);
    uint64_t new_min = mb_cold_enforce_retention(cs, s, 80 * 1024);
    assert(new_min > 1);
    uint64_t after = mb_cold_disk_bytes(cs);
    assert(after < before);

    mb_cold_close(cs);
    mb_stream_destroy(s);

    mb_dedup_table_t *dedup = mb_dedup_create(256);
    mb_router_t *r = mb_router_create(dir, dedup, NULL);
    mb_stream_entry_t *ent = mb_router_get_or_create(r, "auto.s", STREAM_MODE_LOOSE, true, NULL);
    assert(ent && ent->max_cold_bytes == MB_DEFAULT_MAX_COLD_BYTES);
    assert(mb_router_delete_stream(r, "auto.s") == STATUS_OK);
    assert(mb_router_find(r, "auto.s") == NULL);
    mb_router_destroy(r);
    mb_dedup_destroy(dedup);

    u = system("rm -rf /tmp/mb_gap_ret");
    (void)u;
}

static atomic_uint g_got = 0;
static uint64_t g_last_seq = 0;

static void on_msg(uint64_t seq, const uint8_t msg_uuid[16],
                   uint64_t msg_tm_create, const void *payload, uint32_t payload_len,
                   bool is_overwrite_sync, void *ctx) {
    (void)msg_uuid;
    (void)msg_tm_create;
    (void)payload;
    (void)payload_len;
    (void)is_overwrite_sync;
    (void)ctx;
    g_last_seq = seq;
    atomic_fetch_add(&g_got, 1);
}

static void test_item2_and_3_network(void) {
    setenv("MSGBUS_AUTH_TOKEN", "dogbus-test-token", 1);
    const char *dir = "/tmp/mb_gap_net";
    int u = system("rm -rf /tmp/mb_gap_net");
    (void)u;
    pid_t srv = start_daemon("19105", dir);

    mb_client_t *bad = mb_client_connect_auth("127.0.0.1", 19105, "wrong-token");
    assert(bad == NULL);

    mb_client_t *cli = mb_client_connect("127.0.0.1", 19105);
    assert(cli != NULL);

    bool created = false;
    uint64_t min_s = 0, max_s = 0, assigned = 0;
    assert(mb_client_create_stream(cli, "gap.s", STREAM_MODE_LOOSE, 0, false,
                                   &created, &min_s, &max_s) == STATUS_OK);

    uint64_t now_s = (uint64_t)time(NULL);
    uint8_t id1[16] = {0x51, 1}, id2[16] = {0x51, 2};
    assert(mb_client_publish(cli, "gap.s", id1, now_s, 0, "m1", 2, &assigned, &max_s) == STATUS_OK);

    /* Durability: kill immediately after OK; message must survive. */
    mb_client_close(cli);
    kill(srv, SIGKILL);
    waitpid(srv, NULL, 0);
    srv = start_daemon("19105", dir);

    cli = mb_client_connect("127.0.0.1", 19105);
    assert(cli != NULL);
    atomic_store(&g_got, 0);
    assert(mb_client_subscribe_durable(cli, "gap.s", "c1", "", 1, 0, on_msg, NULL) == 0);
    for (int i = 0; i < 50 && atomic_load(&g_got) < 1; i++) usleep(20 * 1000);
    assert(atomic_load(&g_got) >= 1 && g_last_seq == 1);

    /* Unacked durable delivery must be redelivered after disconnect. */
    mb_client_close(cli);
    cli = mb_client_connect("127.0.0.1", 19105);
    assert(cli != NULL);
    assert(mb_client_publish(cli, "gap.s", id2, now_s, 0, "m2", 2, &assigned, &max_s) == STATUS_OK);
    mb_client_set_auto_ack(cli, false);
    atomic_store(&g_got, 0);
    g_last_seq = 0;
    assert(mb_client_subscribe_durable(cli, "gap.s", "c2", "", 1, 0, on_msg, NULL) == 0);
    for (int i = 0; i < 80 && atomic_load(&g_got) < 1; i++) usleep(20 * 1000);
    assert(atomic_load(&g_got) >= 1 && g_last_seq == 1);
    mb_client_close(cli);

    cli = mb_client_connect("127.0.0.1", 19105);
    assert(cli != NULL);
    mb_client_set_auto_ack(cli, false);
    atomic_store(&g_got, 0);
    g_last_seq = 0;
    assert(mb_client_subscribe_durable(cli, "gap.s", "c2", "", 1, 0, on_msg, NULL) == 0);
    for (int i = 0; i < 80 && atomic_load(&g_got) < 1; i++) usleep(20 * 1000);
    assert(atomic_load(&g_got) >= 1 && g_last_seq == 1);
    assert(mb_client_ack(cli, "gap.s", "c2", 1) == STATUS_OK);
    usleep(50 * 1000);

    assert(mb_client_delete_stream(cli, "gap.s") == STATUS_OK);
    mb_client_close(cli);
    stop_daemon(srv);
    u = system("rm -rf /tmp/mb_gap_net");
    (void)u;
}

int main(void) {
    mb_crc32_init();
    test_item1_dedup_and_seq_atomicity();
    test_item1_rollback_append();
    test_item4_wal_lsn_and_checkpoint();
    test_item4_checkpoint_and_cold_overwrite();
    test_item5_retention_compacts_and_default();
    test_item2_and_3_network();
    printf("[PASS] Gap items 1-5 verified\n");
    return 0;
}
