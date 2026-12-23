#include "mb_client.h"
#include "cmn_base.h"

typedef struct {
    int       tid;
    const char *host;
    int       port;
    int       msg_count;
    int       payload_size;
    int       overwrite_pct;
    uint64_t *latencies_us;
    uint64_t  ok_count;
    uint64_t  ow_count;
} bench_worker_arg_t;

static uint64_t now_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000ULL + (uint64_t)ts.tv_nsec / 1000ULL;
}

static int cmp_u64(const void *a, const void *b) {
    uint64_t va = *(const uint64_t *)a;
    uint64_t vb = *(const uint64_t *)b;
    return (va > vb) - (va < vb);
}

static void *bench_thread(void *arg) {
    bench_worker_arg_t *w = (bench_worker_arg_t *)arg;
    mb_client_t *cli = mb_client_connect(w->host, w->port);
    if (!cli) return NULL;

    uint8_t *payload = cmn_alloc((size_t)w->payload_size);
    memset(payload, 'X', (size_t)w->payload_size);

    uint8_t prev_uuid[16] = {0};
    bool has_prev = false;
    uint64_t base_sec = (uint64_t)time(NULL);

    for (int i = 1; i <= w->msg_count; i++) {
        uint8_t uuid[16] = {0};
        bool do_ow = has_prev && ((i % 100) < w->overwrite_pct);
        if (do_ow) {
            cmn_memcpy(uuid, prev_uuid, 16);
        } else {
            uint32_t t = (uint32_t)w->tid;
            uint32_t seq_i = (uint32_t)i;
            cmn_memcpy(uuid, &t, 4);
            cmn_memcpy(uuid + 8, &seq_i, 4);
            cmn_memcpy(prev_uuid, uuid, 16);
            has_prev = true;
        }

        uint64_t assigned = 0, max_s = 0;
        uint64_t t0 = now_us();
        mb_status_t st = mb_client_publish(cli, "bench.stream", uuid, base_sec, 0,
                                           payload, (uint32_t)w->payload_size,
                                           &assigned, &max_s);
        uint64_t t1 = now_us();
        w->latencies_us[i - 1] = t1 - t0;

        if (st == STATUS_OK) {
            w->ok_count++;
            if (do_ow) w->ow_count++;
        }
    }

    cmn_free(payload);
    mb_client_close(cli);
    return NULL;
}

int main(int argc, char **argv) {
    const char *host   = (argc > 1) ? argv[1] : "127.0.0.1";
    int port           = (argc > 2) ? atoi(argv[2]) : 9092;
    int threads        = (argc > 3) ? atoi(argv[3]) : 8;
    int msgs_per_thd   = (argc > 4) ? atoi(argv[4]) : 10000;
    int payload_bytes  = (argc > 5) ? atoi(argv[5]) : 256;
    int overwrite_pct  = (argc > 6) ? atoi(argv[6]) : 10;

    pthread_t *tids = cmn_calloc((size_t)threads, sizeof(pthread_t));
    bench_worker_arg_t *args = cmn_calloc((size_t)threads, sizeof(bench_worker_arg_t));

    uint64_t start_us = now_us();
    for (int i = 0; i < threads; i++) {
        args[i] = (bench_worker_arg_t){
            .tid = i + 1, .host = host, .port = port,
            .msg_count = msgs_per_thd, .payload_size = payload_bytes,
            .overwrite_pct = overwrite_pct,
            .latencies_us = cmn_calloc((size_t)msgs_per_thd, sizeof(uint64_t))
        };
        pthread_create(&tids[i], NULL, bench_thread, &args[i]);
    }

    size_t total_samples = (size_t)threads * (size_t)msgs_per_thd;
    uint64_t *all_lat = cmn_alloc(total_samples * sizeof(uint64_t));
    uint64_t total_ok = 0, total_ow = 0;

    for (int i = 0; i < threads; i++) {
        pthread_join(tids[i], NULL);
        total_ok += args[i].ok_count;
        total_ow += args[i].ow_count;
        cmn_memcpy(all_lat + (size_t)i * (size_t)msgs_per_thd,
                   args[i].latencies_us, (size_t)msgs_per_thd * sizeof(uint64_t));
        cmn_free(args[i].latencies_us);
    }
    uint64_t elapsed_us = now_us() - start_us;
    double elapsed_sec = (double)elapsed_us / 1000000.0;

    qsort(all_lat, total_samples, sizeof(uint64_t), cmp_u64);
    uint64_t p50 = all_lat[total_samples * 50 / 100];
    uint64_t p99 = all_lat[total_samples * 99 / 100];

    printf("=== MessageBus Benchmark Report ===\n");
    printf("Threads=%d, TotalRequests=%zu, Success=%llu (Overwrites=%llu)\n",
           threads, total_samples, (unsigned long long)total_ok, (unsigned long long)total_ow);
    printf("Throughput : %.2f msg/s (%.2f MB/s)\n",
           (double)total_ok / elapsed_sec,
           ((double)total_ok * payload_bytes) / (1048576.0 * elapsed_sec));
    printf("Latency    : P50 = %llu us, P99 = %llu us\n",
           (unsigned long long)p50, (unsigned long long)p99);

    cmn_free(all_lat);
    cmn_free(args);
    cmn_free(tids);
    return 0;
}
