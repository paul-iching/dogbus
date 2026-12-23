#include "mb_dedup.h"
#include "mb_atomic.h"
#include "cmn_base.h"

#define DEDUP_SHARDS 64

typedef struct {
    uint8_t  uuid[16];
    uint64_t orig_seq;
    uint64_t expire_at_sec;
    uint8_t  state;
} dedup_slot_t;

typedef struct {
    pthread_spinlock_t lock;
    dedup_slot_t      *slots;
    size_t             cap;
    size_t             count;
} dedup_shard_t;

struct mb_dedup_table {
    dedup_shard_t shards[DEDUP_SHARDS];
};

static uint64_t hash_uuid(const uint8_t uuid[16]) {
    uint64_t h1, h2;
    cmn_memcpy(&h1, uuid, 8);
    cmn_memcpy(&h2, uuid + 8, 8);
    h1 ^= h2 * 0x9E3779B97F4A7C15ULL;
    h1 ^= (h1 >> 30);
    h1 *= 0xBF58476D1CE4E5B9ULL;
    h1 ^= (h1 >> 27);
    return h1;
}

static void shard_rehash(dedup_shard_t *sh, size_t new_cap) {
    dedup_slot_t *new_slots = cmn_calloc(new_cap, sizeof(dedup_slot_t));
    size_t mask = new_cap - 1;
    size_t alive = 0;
    for (size_t i = 0; i < sh->cap; i++) {
        if (sh->slots[i].state == 1) {
            size_t idx = hash_uuid(sh->slots[i].uuid) & mask;
            while (new_slots[idx].state == 1) idx = (idx + 1) & mask;
            new_slots[idx] = sh->slots[i];
            alive++;
        }
    }
    cmn_free(sh->slots);
    sh->slots = new_slots;
    sh->cap = new_cap;
    sh->count = alive;
}

mb_dedup_table_t *mb_dedup_create(size_t initial_cap_pow2) {
    size_t per_shard = initial_cap_pow2 / DEDUP_SHARDS;
    if (per_shard < 64) per_shard = 64;
    mb_dedup_table_t *t = cmn_calloc(1, sizeof(mb_dedup_table_t));
    if (!t) return NULL;
    for (int i = 0; i < DEDUP_SHARDS; i++) {
        pthread_spin_init(&t->shards[i].lock, PTHREAD_PROCESS_PRIVATE);
        t->shards[i].cap = per_shard;
        t->shards[i].slots = cmn_calloc(per_shard, sizeof(dedup_slot_t));
    }
    return t;
}

void mb_dedup_destroy(mb_dedup_table_t *t) {
    if (!t) return;
    for (int i = 0; i < DEDUP_SHARDS; i++) {
        pthread_spin_destroy(&t->shards[i].lock);
        cmn_free(t->shards[i].slots);
    }
    cmn_free(t);
}

bool mb_dedup_upsert(mb_dedup_table_t *t, const uint8_t uuid[16],
                     uint64_t now_sec, uint64_t candidate_new_seq,
                     uint64_t *out_orig_seq) {
    uint64_t h = hash_uuid(uuid);
    dedup_shard_t *sh = &t->shards[h & (DEDUP_SHARDS - 1)];

    pthread_spin_lock(&sh->lock);
    if (sh->count * 10 >= sh->cap * 7) shard_rehash(sh, sh->cap * 2);

    size_t mask = sh->cap - 1;
    size_t idx = (h >> 6) & mask;
    size_t first_avail = SIZE_MAX;

    for (size_t probe = 0; probe < sh->cap; probe++) {
        dedup_slot_t *s = &sh->slots[idx];
        if (s->state == 0) {
            if (first_avail == SIZE_MAX) first_avail = idx;
            break;
        }
        if (s->state == 1) {
            if (now_sec >= s->expire_at_sec) {
                s->state = 2;
                sh->count--;
                if (first_avail == SIZE_MAX) first_avail = idx;
            } else if (cmn_memcmp(s->uuid, uuid, 16) == 0) {
                s->expire_at_sec = now_sec + MB_DEDUP_TTL_SEC;
                *out_orig_seq = s->orig_seq;
                pthread_spin_unlock(&sh->lock);
                return true;
            }
        } else if (s->state == 2 && first_avail == SIZE_MAX) {
            first_avail = idx;
        }
        idx = (idx + 1) & mask;
    }

    dedup_slot_t *ins = &sh->slots[first_avail];
    cmn_memcpy(ins->uuid, uuid, 16);
    ins->orig_seq = candidate_new_seq;
    ins->expire_at_sec = now_sec + MB_DEDUP_TTL_SEC;
    ins->state = 1;
    sh->count++;

    *out_orig_seq = candidate_new_seq;
    pthread_spin_unlock(&sh->lock);
    return false;
}

bool mb_dedup_remove(mb_dedup_table_t *t, const uint8_t uuid[16]) {
    if (!t || !uuid) return false;
    uint64_t h = hash_uuid(uuid);
    dedup_shard_t *sh = &t->shards[h & (DEDUP_SHARDS - 1)];

    pthread_spin_lock(&sh->lock);
    size_t mask = sh->cap - 1;
    size_t idx = (h >> 6) & mask;
    for (size_t probe = 0; probe < sh->cap; probe++) {
        dedup_slot_t *s = &sh->slots[idx];
        if (s->state == 0) break;
        if (s->state == 1 && cmn_memcmp(s->uuid, uuid, 16) == 0) {
            s->state = 2;
            sh->count--;
            pthread_spin_unlock(&sh->lock);
            return true;
        }
        idx = (idx + 1) & mask;
    }
    pthread_spin_unlock(&sh->lock);
    return false;
}

size_t mb_dedup_purge_expired(mb_dedup_table_t *t, uint64_t now_sec) {
    size_t purged = 0;
    for (int i = 0; i < DEDUP_SHARDS; i++) {
        dedup_shard_t *sh = &t->shards[i];
        pthread_spin_lock(&sh->lock);
        for (size_t j = 0; j < sh->cap; j++) {
            if (sh->slots[j].state == 1 && now_sec >= sh->slots[j].expire_at_sec) {
                sh->slots[j].state = 2;
                sh->count--;
                purged++;
            }
        }
        pthread_spin_unlock(&sh->lock);
    }
    return purged;
}

size_t mb_dedup_active_count(const mb_dedup_table_t *t) {
    size_t total = 0;
    for (int i = 0; i < DEDUP_SHARDS; i++) total += t->shards[i].count;
    return total;
}
