#include "mb_consumer.h"
#include "cmn_base.h"
#include <pthread.h>

typedef struct __attribute__((packed)) {
    uint32_t magic;
    uint8_t  stream_len;
    uint8_t  name_len;
    uint8_t  group_len;
    uint8_t  reserved;
    uint64_t acked_seq;
    char     stream[64];
    char     name[MB_CONSUMER_NAME_MAX];
    char     group[MB_CONSUMER_NAME_MAX];
} mb_consumer_disk_rec_t;

#define MB_CONSUMER_MAGIC 0x434F4E53U

struct mb_consumer_store {
    char data_dir[448];
    pthread_mutex_t lock;
    mb_durable_consumer_t items[MB_CONSUMER_MAX];
    size_t count;
};

static void persist_locked(mb_consumer_store_t *st) {
    char path[512], tmp[520];
    cmn_snprintf(path, sizeof(path), "%s/consumers.meta", st->data_dir);
    cmn_snprintf(tmp, sizeof(tmp), "%s/consumers.meta.tmp", st->data_dir);
    FILE *fp = fopen(tmp, "wb");
    if (!fp) return;
    for (size_t i = 0; i < st->count; i++) {
        mb_durable_consumer_t *c = &st->items[i];
        if (!c->in_use || c->name[0] == '\0') continue;
        mb_consumer_disk_rec_t rec;
        memset(&rec, 0, sizeof(rec));
        rec.magic = MB_CONSUMER_MAGIC;
        rec.stream_len = (uint8_t)cmn_strlen(c->stream);
        rec.name_len = (uint8_t)cmn_strlen(c->name);
        rec.group_len = (uint8_t)cmn_strlen(c->group);
        rec.acked_seq = c->acked_seq;
        cmn_memcpy(rec.stream, c->stream, rec.stream_len);
        cmn_memcpy(rec.name, c->name, rec.name_len);
        cmn_memcpy(rec.group, c->group, rec.group_len);
        if (fwrite(&rec, sizeof(rec), 1, fp) != 1) {
            fclose(fp);
            unlink(tmp);
            return;
        }
    }
    fflush(fp);
    if (fsync(fileno(fp)) != 0) {
        fclose(fp);
        return;
    }
    fclose(fp);
    if (rename(tmp, path) != 0) unlink(tmp);
}

static void load_locked(mb_consumer_store_t *st) {
    char path[512];
    cmn_snprintf(path, sizeof(path), "%s/consumers.meta", st->data_dir);
    FILE *fp = fopen(path, "rb");
    if (!fp) return;
    mb_consumer_disk_rec_t rec;
    while (fread(&rec, sizeof(rec), 1, fp) == 1 && st->count < MB_CONSUMER_MAX) {
        if (rec.magic != MB_CONSUMER_MAGIC || rec.stream_len == 0 || rec.name_len == 0) break;
        mb_durable_consumer_t *c = &st->items[st->count++];
        memset(c, 0, sizeof(*c));
        rec.stream[rec.stream_len < 64 ? rec.stream_len : 63] = '\0';
        rec.name[rec.name_len < MB_CONSUMER_NAME_MAX ? rec.name_len : MB_CONSUMER_NAME_MAX - 1] = '\0';
        rec.group[rec.group_len < MB_CONSUMER_NAME_MAX ? rec.group_len : MB_CONSUMER_NAME_MAX - 1] = '\0';
        cmn_snprintf(c->stream, sizeof(c->stream), "%s", rec.stream);
        cmn_snprintf(c->name, sizeof(c->name), "%s", rec.name);
        cmn_snprintf(c->group, sizeof(c->group), "%s", rec.group);
        c->acked_seq = rec.acked_seq;
        c->deliver_seq = rec.acked_seq + 1;
        c->in_use = true;
    }
    fclose(fp);
}

mb_consumer_store_t *mb_consumer_store_open(const char *data_dir) {
    mb_consumer_store_t *st = cmn_calloc(1, sizeof(*st));
    if (!st) return NULL;
    cmn_snprintf(st->data_dir, sizeof(st->data_dir), "%s", data_dir);
    pthread_mutex_init(&st->lock, NULL);
    load_locked(st);
    return st;
}

void mb_consumer_store_close(mb_consumer_store_t *st) {
    if (!st) return;
    pthread_mutex_lock(&st->lock);
    persist_locked(st);
    pthread_mutex_unlock(&st->lock);
    pthread_mutex_destroy(&st->lock);
    cmn_free(st);
}

static mb_durable_consumer_t *find_named_locked(mb_consumer_store_t *st,
                                                const char *stream,
                                                const char *name) {
    for (size_t i = 0; i < st->count; i++) {
        if (st->items[i].in_use &&
            strcmp(st->items[i].stream, stream) == 0 &&
            strcmp(st->items[i].name, name) == 0) {
            return &st->items[i];
        }
    }
    return NULL;
}

mb_durable_consumer_t *mb_consumer_attach(mb_consumer_store_t *st,
                                          const char *stream,
                                          const char *name,
                                          const char *group,
                                          uint64_t begin_seq,
                                          uint64_t min_seq,
                                          uint64_t max_seq,
                                          uint64_t conn_id) {
    if (!st || !stream || !name || name[0] == '\0') return NULL;
    pthread_mutex_lock(&st->lock);
    mb_durable_consumer_t *c = find_named_locked(st, stream, name);
    uint64_t group_acked = 0;
    bool group_seen = false;
    if (group && group[0]) {
        for (size_t i = 0; i < st->count; i++) {
            if (st->items[i].in_use &&
                strcmp(st->items[i].stream, stream) == 0 &&
                strcmp(st->items[i].group, group) == 0) {
                if (!group_seen || st->items[i].acked_seq > group_acked) {
                    group_acked = st->items[i].acked_seq;
                }
                group_seen = true;
            }
        }
    }
    if (!c) {
        if (st->count >= MB_CONSUMER_MAX) {
            pthread_mutex_unlock(&st->lock);
            return NULL;
        }
        c = &st->items[st->count++];
        memset(c, 0, sizeof(*c));
        cmn_snprintf(c->stream, sizeof(c->stream), "%s", stream);
        cmn_snprintf(c->name, sizeof(c->name), "%s", name);
        if (group) cmn_snprintf(c->group, sizeof(c->group), "%s", group);
        if (group_seen) c->acked_seq = group_acked;
        else if (begin_seq == 0) c->acked_seq = max_seq;
        else if (begin_seq == UINT64_MAX) c->acked_seq = (min_seq > 0) ? min_seq - 1 : 0;
        else c->acked_seq = begin_seq > 0 ? begin_seq - 1 : 0;
        c->in_use = true;
    } else if (group && group[0]) {
        cmn_snprintf(c->group, sizeof(c->group), "%s", group);
        if (group_seen && group_acked > c->acked_seq) c->acked_seq = group_acked;
    }
    c->owner_conn = conn_id;
    c->deliver_seq = c->acked_seq + 1;
    if (min_seq > 0 && c->deliver_seq < min_seq) c->deliver_seq = min_seq;
    persist_locked(st);
    pthread_mutex_unlock(&st->lock);
    return c;
}

void mb_consumer_detach(mb_consumer_store_t *st, uint64_t conn_id) {
    if (!st) return;
    pthread_mutex_lock(&st->lock);
    for (size_t i = 0; i < st->count; i++) {
        if (st->items[i].in_use && st->items[i].owner_conn == conn_id) {
            st->items[i].owner_conn = 0;
            st->items[i].deliver_seq = st->items[i].acked_seq + 1;
        }
    }
    persist_locked(st);
    pthread_mutex_unlock(&st->lock);
}

mb_status_t mb_consumer_ack(mb_consumer_store_t *st, const char *stream,
                            const char *name, uint64_t seq, uint64_t conn_id) {
    if (!st || !stream || !name) return ERR_STREAM_NOT_FOUND;
    pthread_mutex_lock(&st->lock);
    mb_durable_consumer_t *c = find_named_locked(st, stream, name);
    if (!c) {
        pthread_mutex_unlock(&st->lock);
        return ERR_STREAM_NOT_FOUND;
    }
    if (c->owner_conn != 0 && c->owner_conn != conn_id && c->group[0] == '\0') {
        pthread_mutex_unlock(&st->lock);
        return ERR_FORBIDDEN;
    }
    if (seq > c->acked_seq) c->acked_seq = seq;
    if (c->deliver_seq <= c->acked_seq) c->deliver_seq = c->acked_seq + 1;
    c->nack_count = 0;
    if (c->group[0]) {
        for (size_t i = 0; i < st->count; i++) {
            mb_durable_consumer_t *peer = &st->items[i];
            if (!peer->in_use || peer == c) continue;
            if (strcmp(peer->stream, stream) != 0 || strcmp(peer->group, c->group) != 0) continue;
            if (seq > peer->acked_seq) peer->acked_seq = seq;
            if (peer->deliver_seq <= peer->acked_seq) peer->deliver_seq = peer->acked_seq + 1;
        }
    }
    persist_locked(st);
    pthread_mutex_unlock(&st->lock);
    return STATUS_OK;
}

mb_status_t mb_consumer_nack(mb_consumer_store_t *st, const char *stream,
                             const char *name, uint64_t seq, uint64_t conn_id,
                             bool *out_to_dlq) {
    if (out_to_dlq) *out_to_dlq = false;
    if (!st || !stream || !name) return ERR_STREAM_NOT_FOUND;
    pthread_mutex_lock(&st->lock);
    mb_durable_consumer_t *c = find_named_locked(st, stream, name);
    if (!c) {
        pthread_mutex_unlock(&st->lock);
        return ERR_STREAM_NOT_FOUND;
    }
    (void)conn_id;
    if (c->nack_seq != seq) {
        c->nack_seq = seq;
        c->nack_count = 1;
    } else {
        c->nack_count++;
    }
    c->deliver_seq = seq;
    if (c->nack_count >= MB_NACK_DLQ_LIMIT) {
        if (seq > c->acked_seq) c->acked_seq = seq;
        c->deliver_seq = c->acked_seq + 1;
        c->nack_count = 0;
        if (out_to_dlq) *out_to_dlq = true;
    }
    persist_locked(st);
    pthread_mutex_unlock(&st->lock);
    return STATUS_OK;
}

bool mb_consumer_copy_by_conn(mb_consumer_store_t *st, uint64_t conn_id,
                              const char *stream, mb_durable_consumer_t *out) {
    if (!st || !out) return false;
    pthread_mutex_lock(&st->lock);
    bool found = false;
    for (size_t i = 0; i < st->count; i++) {
        if (st->items[i].in_use && st->items[i].owner_conn == conn_id &&
            (!stream || strcmp(st->items[i].stream, stream) == 0)) {
            *out = st->items[i];
            found = true;
            break;
        }
    }
    pthread_mutex_unlock(&st->lock);
    return found;
}

void mb_consumer_mark_delivered(mb_consumer_store_t *st, const char *stream,
                                const char *name, uint64_t seq) {
    if (!st || !stream || !name) return;
    pthread_mutex_lock(&st->lock);
    mb_durable_consumer_t *c = find_named_locked(st, stream, name);
    if (c && seq >= c->deliver_seq) c->deliver_seq = seq + 1;
    pthread_mutex_unlock(&st->lock);
}

bool mb_consumer_group_should_deliver(mb_consumer_store_t *st,
                                      const mb_durable_consumer_t *c) {
    if (!c) return false;
    if (c->group[0] == '\0') return true;
    pthread_mutex_lock(&st->lock);
    uint64_t winner = c->owner_conn;
    for (size_t i = 0; i < st->count; i++) {
        if (st->items[i].in_use &&
            strcmp(st->items[i].stream, c->stream) == 0 &&
            strcmp(st->items[i].group, c->group) == 0 &&
            st->items[i].owner_conn != 0) {
            if (winner == 0 || st->items[i].owner_conn < winner) {
                winner = st->items[i].owner_conn;
            }
        }
    }
    pthread_mutex_unlock(&st->lock);
    return winner == c->owner_conn;
}
