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

static pid_t spawn_server(const char *port_str, const char *data_dir) {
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

int main(void) {
    setenv("MSGBUS_AUTH_TOKEN", "dogbus-test-token", 1);
    const char *dir = "/tmp/mb_chaos_data";
    int u1 = system("rm -rf /tmp/mb_chaos_data");
    (void)u1;

    pid_t srv = spawn_server("19095", dir);
    mb_client_t *prod = mb_client_connect("127.0.0.1", 19095);
    assert(prod != NULL);

    uint64_t now_s = (uint64_t)time(NULL);
    uint8_t id1[16] = {0xCC, 1}, id2[16] = {0xCC, 2};
    uint64_t assigned = 0, max_s = 0;

    assert(mb_client_publish(prod, "stream.alpha", id1, now_s, 1, "alpha-v1", 8,
                             &assigned, &max_s) == STATUS_OK && assigned == 1);
    assert(mb_client_publish(prod, "stream.beta", id2, now_s, 1, "beta-v1", 7,
                             &assigned, &max_s) == STATUS_OK && assigned == 1);

    assert(mb_client_publish(prod, "stream.alpha", id1, now_s + 2, 1, "alpha-v2-latest", 15,
                             &assigned, &max_s) == STATUS_OK && assigned == 1);

    usleep(250 * 1000);
    mb_client_close(prod);

    kill(srv, SIGKILL);
    waitpid(srv, NULL, 0);

    srv = spawn_server("19095", dir);
    mb_client_t *prod2 = mb_client_connect("127.0.0.1", 19095);
    assert(prod2 != NULL);

    assert(mb_client_publish(prod2, "stream.alpha", id1, now_s + 10, 1, "alpha-v3-post-crash", 19,
                             &assigned, &max_s) == STATUS_OK);
    assert(assigned == 1 && max_s == 1);

    uint8_t id3[16] = {0xCC, 3};
    assert(mb_client_publish(prod2, "stream.alpha", id3, now_s + 11, 2, "alpha-msg-2", 11,
                             &assigned, &max_s) == STATUS_OK);
    assert(assigned == 2 && max_s == 2);

    mb_client_close(prod2);
    kill(srv, SIGTERM);
    waitpid(srv, NULL, 0);
    int u2 = system("rm -rf /tmp/mb_chaos_data");
    (void)u2;

    printf("[PASS] Chaos SIGKILL power-loss test & dynamic multi-stream routing verified\n");
    return 0;
}
