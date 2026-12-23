#include "mb_client.h"
#include <assert.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static atomic_uint g_delivered_cnt = 0;
static atomic_uint g_overwrite_sync_cnt = 0;
static char g_latest_seq1_payload[128];

static void on_msg_delivered(uint64_t seq, const uint8_t msg_uuid[16],
                             uint64_t msg_tm_create,
                             const void *payload, uint32_t payload_len,
                             bool is_overwrite_sync, void *ctx) {
    (void)msg_uuid;
    (void)msg_tm_create;
    (void)ctx;
    if (seq == 1 && payload_len < sizeof(g_latest_seq1_payload)) {
        memcpy(g_latest_seq1_payload, payload, payload_len);
        g_latest_seq1_payload[payload_len] = '\0';
    }
    if (is_overwrite_sync) atomic_fetch_add(&g_overwrite_sync_cnt, 1);
    else atomic_fetch_add(&g_delivered_cnt, 1);
}

int main(void) {
    setenv("MSGBUS_AUTH_TOKEN", "dogbus-test-token", 1);
    int u1 = system("rm -rf /tmp/mb_e2e_data");
    (void)u1;
    pid_t srv_pid = fork();
    if (srv_pid == 0) {
        int nullfd = open("/dev/null", O_RDWR);
        if (nullfd >= 0) {
            dup2(nullfd, STDOUT_FILENO);
            dup2(nullfd, STDERR_FILENO);
        }
        execl("./msgbusd", "msgbusd", "19092", "/tmp/mb_e2e_data", NULL);
        perror("execl msgbusd failed");
        exit(1);
    }

    usleep(300 * 1000);

    mb_client_t *cons = mb_client_connect("127.0.0.1", 19092);
    mb_client_t *prod = mb_client_connect("127.0.0.1", 19092);
    assert(cons != NULL && prod != NULL);

    assert(mb_client_subscribe(cons, "default", 1, 500, on_msg_delivered, NULL) == 0);

    uint64_t now_s = (uint64_t)time(NULL);
    uint8_t id1[16] = {0x11, 1}, id2[16] = {0x11, 2}, id3[16] = {0x11, 3};
    uint64_t assigned = 0, max_s = 0;

    assert(mb_client_publish(prod, "default", id1, now_s, 1, "order-init", 10,
                             &assigned, &max_s) == STATUS_OK && assigned == 1);

    assert(mb_client_publish(prod, "default", id3, now_s, 3, "order-3", 7,
                             &assigned, &max_s) == ERR_SEQ_GAP && max_s == 1);

    assert(mb_client_publish(prod, "default", id2, now_s, 2, "order-2", 7,
                             &assigned, &max_s) == STATUS_OK && assigned == 2);
    assert(mb_client_publish(prod, "default", id3, now_s, 3, "order-3", 7,
                             &assigned, &max_s) == STATUS_OK && assigned == 3);

    for (int i = 0; i < 50 && atomic_load(&g_delivered_cnt) < 3; i++) usleep(20 * 1000);
    assert(atomic_load(&g_delivered_cnt) == 3);
    assert(strcmp(g_latest_seq1_payload, "order-init") == 0);

    assert(mb_client_publish(prod, "default", id1, now_s + 5, 1, "order-final-v2", 14,
                             &assigned, &max_s) == STATUS_OK);
    assert(assigned == 1 && max_s == 3);

    for (int i = 0; i < 50 && atomic_load(&g_overwrite_sync_cnt) < 1; i++) usleep(20 * 1000);
    assert(atomic_load(&g_overwrite_sync_cnt) == 1);
    assert(strcmp(g_latest_seq1_payload, "order-final-v2") == 0);

    mb_client_close(prod);
    mb_client_close(cons);

    kill(srv_pid, SIGTERM);
    waitpid(srv_pid, NULL, 0);
    int u2 = system("rm -rf /tmp/mb_e2e_data");
    (void)u2;

    printf("[PASS] End-to-End TCP network test verified\n");
    return 0;
}
