#include "mb_ringbuf.h"
#include "mb_hazard.h"
#include "mb_crc32.h"
#include <assert.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>

#define PRODUCERS 8
#define MSGS_PER_PROD 100000

static mb_mpsc_queue_t g_queue;
static atomic_size_t g_reclaimed_cnt = 0;
static _Atomic(void *) g_shared_frame;
static mb_hp_domain_t *g_hp_dom;

static void on_reclaim(void *ptr, void *ctx) {
    (void)ctx;
    free(ptr);
    atomic_fetch_add(&g_reclaimed_cnt, 1);
}

static void *producer_worker(void *arg) {
    uintptr_t tid = (uintptr_t)arg;
    for (size_t i = 1; i <= MSGS_PER_PROD; i++) {
        uintptr_t val = (tid << 32) | i;
        while (!mb_mpsc_push(&g_queue, (void *)val)) mb_cpu_relax();
    }
    return NULL;
}

static void *hp_reader_worker(void *arg) {
    (void)arg;
    mb_hp_record_t *rec = mb_hp_register_thread(g_hp_dom);
    assert(rec != NULL);
    for (int i = 0; i < 50000; i++) {
        uint64_t *frame = mb_hp_protect(rec, 0, &g_shared_frame);
        if (frame) assert(*frame == 0xCAFEBABEDEADBEEFULL);
        mb_hp_clear(rec, 0);
    }
    mb_hp_unregister_thread(rec);
    return NULL;
}

static void *hp_writer_worker(void *arg) {
    (void)arg;
    mb_hp_record_t *rec = mb_hp_register_thread(g_hp_dom);
    assert(rec != NULL);
    for (int i = 0; i < 2000; i++) {
        uint64_t *next = malloc(sizeof(uint64_t));
        *next = 0xCAFEBABEDEADBEEFULL;
        uint64_t *old = atomic_exchange_explicit(&g_shared_frame, next, memory_order_acq_rel);
        if (old) mb_hp_retire(g_hp_dom, rec, old);
    }
    mb_hp_scan(g_hp_dom, rec);
    mb_hp_unregister_thread(rec);
    return NULL;
}

int main(void) {
    mb_crc32_init();
    assert(mb_crc32_compute(0, "123456789", 9) == 0xCBF43926U);

    assert(mb_mpsc_init(&g_queue, 16384) == 0);
    pthread_t prods[PRODUCERS];
    for (uintptr_t i = 0; i < PRODUCERS; i++) {
        pthread_create(&prods[i], NULL, producer_worker, (void *)(i + 1));
    }

    size_t consumed = 0;
    const size_t total = PRODUCERS * MSGS_PER_PROD;
    while (consumed < total) {
        void *item = NULL;
        if (mb_mpsc_pop(&g_queue, &item)) consumed++;
        else mb_cpu_relax();
    }
    for (int i = 0; i < PRODUCERS; i++) pthread_join(prods[i], NULL);
    mb_mpsc_destroy(&g_queue);

    g_hp_dom = mb_hp_domain_create(on_reclaim, NULL);
    uint64_t *init_frame = malloc(sizeof(uint64_t));
    *init_frame = 0xCAFEBABEDEADBEEFULL;
    atomic_init(&g_shared_frame, init_frame);

    pthread_t readers[4], writer;
    for (int i = 0; i < 4; i++) pthread_create(&readers[i], NULL, hp_reader_worker, NULL);
    pthread_create(&writer, NULL, hp_writer_worker, NULL);

    pthread_join(writer, NULL);
    for (int i = 0; i < 4; i++) pthread_join(readers[i], NULL);

    free(atomic_load(&g_shared_frame));
    mb_hp_domain_destroy(g_hp_dom);

    assert(atomic_load(&g_reclaimed_cnt) == 2000);
    printf("[PASS] Sprint 0 core primitives verified\n");
    return 0;
}
