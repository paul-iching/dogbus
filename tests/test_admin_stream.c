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

static pid_t start_daemon(const char *port_str, const char *data_dir) {
    pid_t pid = fork();
    if (pid == 0) {
        int nullfd = open("/dev/null", O_RDWR);
        if (nullfd >= 0) {
            dup2(nullfd, STDOUT_FILENO);
            dup2(nullfd, STDERR_FILENO);
        }
        execl("./msgbusd", "msgbusd", port_str, data_dir, NULL);
        perror("execl msgbusd failed");
        exit(1);
    }
    usleep(300 * 1000);
    return pid;
}

static void stop_daemon(pid_t pid) {
    kill(pid, SIGTERM);
    waitpid(pid, NULL, 0);
}

int main(void) {
    setenv("MSGBUS_AUTH_TOKEN", "dogbus-test-token", 1);
    const char *port_str = "19098";
    const int port = 19098;
    const char *data_dir = "/tmp/mb_admin_stream_test";
    int u1 = system("rm -rf /tmp/mb_admin_stream_test");
    (void)u1;

    pid_t srv = start_daemon(port_str, data_dir);
    mb_client_t *cli = mb_client_connect("127.0.0.1", port);
    assert(cli != NULL);

    bool created = false;
    uint64_t min_s = 0, max_s = 0, assigned = 0;
    uint64_t now_s = (uint64_t)time(NULL);

    mb_status_t st = mb_client_create_stream(
        cli, "orders.strict", STREAM_MODE_STRICT,
        512ULL * 1024ULL * 1024ULL, false, &created, &min_s, &max_s);
    assert(st == STATUS_OK && created == true && min_s == 0 && max_s == 0);

    st = mb_client_create_stream(
        cli, "orders.strict", STREAM_MODE_STRICT,
        512ULL * 1024ULL * 1024ULL, false, &created, &min_s, &max_s);
    assert(st == ERR_STREAM_EXISTS);

    st = mb_client_create_stream(
        cli, "orders.strict", STREAM_MODE_LOOSE,
        512ULL * 1024ULL * 1024ULL, true, &created, &min_s, &max_s);
    assert(st == STATUS_OK && created == false);

    st = mb_client_create_stream(
        cli, "metrics.loose", STREAM_MODE_LOOSE,
        1024ULL * 1024ULL * 1024ULL, false, &created, &min_s, &max_s);
    assert(st == STATUS_OK && created == true);

    uint8_t ul1[16] = {0x22, 1}, ul2[16] = {0x22, 2};
    assert(mb_client_publish(cli, "metrics.loose", ul1, now_s, 99, "m1", 2,
                             &assigned, &max_s) == STATUS_OK && assigned == 1);
    assert(mb_client_publish(cli, "metrics.loose", ul2, now_s, 500, "m2", 2,
                             &assigned, &max_s) == STATUS_OK && assigned == 2);

    uint8_t us1[16] = {0x33, 1}, us2[16] = {0x33, 2}, us4[16] = {0x33, 4};
    assert(mb_client_publish(cli, "orders.strict", us1, now_s, 1, "ord-1", 5,
                             &assigned, &max_s) == STATUS_OK && assigned == 1);

    st = mb_client_publish(cli, "orders.strict", us4, now_s, 4, "ord-4", 5,
                           &assigned, &max_s);
    assert(st == ERR_SEQ_GAP && max_s == 1);

    assert(mb_client_publish(cli, "orders.strict", us2, now_s, 2, "ord-2", 5,
                             &assigned, &max_s) == STATUS_OK && assigned == 2);

    mb_client_close(cli);
    stop_daemon(srv);

    srv = start_daemon(port_str, data_dir);
    mb_client_t *cli2 = mb_client_connect("127.0.0.1", port);
    assert(cli2 != NULL);

    st = mb_client_create_stream(cli2, "orders.strict", STREAM_MODE_STRICT,
                                 0, false, &created, &min_s, &max_s);
    assert(st == ERR_STREAM_EXISTS);

    st = mb_client_create_stream(cli2, "orders.strict", STREAM_MODE_STRICT,
                                 0, true, &created, &min_s, &max_s);
    assert(st == STATUS_OK && created == false && min_s == 1 && max_s == 2);

    uint8_t us5[16] = {0x33, 5};
    st = mb_client_publish(cli2, "orders.strict", us5, now_s + 5, 5, "ord-5", 5,
                           &assigned, &max_s);
    assert(st == ERR_SEQ_GAP && max_s == 2);

    assert(mb_client_publish(cli2, "orders.strict", us1, now_s + 6, 1, "ord-1-ow", 8,
                             &assigned, &max_s) == STATUS_OK && assigned == 1 && max_s == 2);

    uint8_t ul3[16] = {0x22, 3};
    assert(mb_client_publish(cli2, "metrics.loose", ul3, now_s + 6, 888, "m3", 2,
                             &assigned, &max_s) == STATUS_OK && assigned == 3);

    mb_client_close(cli2);
    stop_daemon(srv);
    int u2 = system("rm -rf /tmp/mb_admin_stream_test");
    (void)u2;

    printf("[PASS] test_admin_stream verified\n");
    return 0;
}
