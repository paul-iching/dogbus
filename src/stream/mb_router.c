#include "mb_router.h"
#include "mb_recovery.h"
#include "cmn_base.h"

#define MB_STREAM_META_MAGIC 0x534D4554U

typedef struct __attribute__((packed)) {
    uint32_t magic;
    uint8_t  mode;
    uint8_t  name_len;
    uint16_t reserved;
    uint64_t max_cold_bytes;
    char     name[MB_STREAM_NAME_MAX];
} mb_stream_meta_rec_t;

struct mb_router {
    char                 data_dir[448];
    mb_dedup_table_t    *dedup;
    mb_server_manager_t *manager;
    pthread_rwlock_t     rwlock;
    mb_stream_entry_t   *entries[MB_ROUTER_MAX_STREAMS];
    size_t               count;
};

static uint64_t now_unix_sec(void) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    return (uint64_t)ts.tv_sec;
}

static void persist_stream_meta(const char *data_dir, const mb_stream_entry_t *ent) {
    mkdir(data_dir, 0755);
    char meta_path[512];
    int n = cmn_snprintf(meta_path, sizeof(meta_path), "%s/streams.meta", data_dir);
    if (n < 0 || (size_t)n >= sizeof(meta_path)) return;
    FILE *fp = fopen(meta_path, "ab");
    if (!fp) return;

    mb_stream_meta_rec_t rec;
    memset(&rec, 0, sizeof(rec));
    rec.magic          = MB_STREAM_META_MAGIC;
    rec.mode           = (uint8_t)ent->stream->mode;
    rec.name_len       = (uint8_t)cmn_strlen(ent->name);
    rec.max_cold_bytes = ent->max_cold_bytes;
    cmn_memcpy(rec.name, ent->name, rec.name_len);

    if (fwrite(&rec, sizeof(rec), 1, fp) != 1) {
        fclose(fp);
        return;
    }
    fflush(fp);
    if (fsync(fileno(fp)) != 0) {
        fclose(fp);
        return;
    }
    fclose(fp);
}

static void rewrite_stream_meta(mb_router_t *r) {
    char meta_path[512], tmp_path[520];
    cmn_snprintf(meta_path, sizeof(meta_path), "%s/streams.meta", r->data_dir);
    cmn_snprintf(tmp_path, sizeof(tmp_path), "%s/streams.meta.tmp", r->data_dir);
    FILE *fp = fopen(tmp_path, "wb");
    if (!fp) return;
    for (size_t i = 0; i < r->count; i++) {
        mb_stream_entry_t *ent = r->entries[i];
        mb_stream_meta_rec_t rec;
        memset(&rec, 0, sizeof(rec));
        rec.magic          = MB_STREAM_META_MAGIC;
        rec.mode           = (uint8_t)ent->stream->mode;
        rec.name_len       = (uint8_t)cmn_strlen(ent->name);
        rec.max_cold_bytes = ent->max_cold_bytes;
        cmn_memcpy(rec.name, ent->name, rec.name_len);
        if (fwrite(&rec, sizeof(rec), 1, fp) != 1) {
            fclose(fp);
            unlink(tmp_path);
            return;
        }
    }
    fflush(fp);
    if (fsync(fileno(fp)) != 0) {
        fclose(fp);
        return;
    }
    fclose(fp);
    if (rename(tmp_path, meta_path) != 0) unlink(tmp_path);
}

static void load_persisted_streams(mb_router_t *r) {
    char meta_path[512];
    int n = cmn_snprintf(meta_path, sizeof(meta_path), "%s/streams.meta", r->data_dir);
    if (n < 0 || (size_t)n >= sizeof(meta_path)) return;
    FILE *fp = fopen(meta_path, "rb");
    if (!fp) return;

    mb_stream_meta_rec_t rec;
    while (fread(&rec, sizeof(rec), 1, fp) == 1) {
        if (rec.magic != MB_STREAM_META_MAGIC || rec.name_len == 0 ||
            rec.name_len >= MB_STREAM_NAME_MAX) {
            break;
        }
        rec.name[rec.name_len] = '\0';

        bool exists = false;
        for (size_t i = 0; i < r->count; i++) {
            if (strcmp(r->entries[i]->name, rec.name) == 0) {
                exists = true;
                break;
            }
        }
        if (exists || r->count >= MB_ROUTER_MAX_STREAMS) continue;

        mb_stream_entry_t *ent = cmn_calloc(1, sizeof(mb_stream_entry_t));
        cmn_snprintf(ent->name, sizeof(ent->name), "%s", rec.name);
        ent->max_cold_bytes = rec.max_cold_bytes ? rec.max_cold_bytes : MB_DEFAULT_MAX_COLD_BYTES;
        ent->stream = mb_stream_create(ent->name, (mb_stream_mode_t)rec.mode);
        ent->cold   = mb_cold_open(r->data_dir, ent->name);

        mb_recovery_stats_t rstats;
        mb_recover_engine(r->data_dir, ent->name, ent->stream, ent->cold,
                          r->dedup, now_unix_sec(), &rstats);

        if (r->manager) {
            mb_manager_register_stream(r->manager, ent->stream, ent->cold, ent->max_cold_bytes);
        }
        r->entries[r->count++] = ent;
    }
    fclose(fp);
}

mb_router_t *mb_router_create(const char *data_dir,
                              mb_dedup_table_t *dedup,
                              mb_server_manager_t *manager) {
    mb_router_t *r = cmn_calloc(1, sizeof(mb_router_t));
    if (!r) return NULL;
    cmn_snprintf(r->data_dir, sizeof(r->data_dir), "%s", data_dir);
    r->dedup = dedup;
    r->manager = manager;
    pthread_rwlock_init(&r->rwlock, NULL);
    load_persisted_streams(r);
    return r;
}

void mb_router_destroy(mb_router_t *r) {
    if (!r) return;
    pthread_rwlock_wrlock(&r->rwlock);
    for (size_t i = 0; i < r->count; i++) {
        mb_cold_close(r->entries[i]->cold);
        mb_stream_destroy(r->entries[i]->stream);
        cmn_free(r->entries[i]);
    }
    pthread_rwlock_unlock(&r->rwlock);
    pthread_rwlock_destroy(&r->rwlock);
    cmn_free(r);
}

mb_stream_entry_t *mb_router_find(mb_router_t *r, const char *name) {
    pthread_rwlock_rdlock(&r->rwlock);
    mb_stream_entry_t *found = NULL;
    for (size_t i = 0; i < r->count; i++) {
        if (strcmp(r->entries[i]->name, name) == 0) {
            found = r->entries[i];
            break;
        }
    }
    pthread_rwlock_unlock(&r->rwlock);
    return found;
}

mb_status_t mb_router_create_stream_explicit(mb_router_t *r,
                                             const char *name,
                                             mb_stream_mode_t mode,
                                             uint64_t max_cold_bytes,
                                             bool if_not_exists,
                                             mb_stream_entry_t **out_ent,
                                             bool *out_created) {
    if (out_created) *out_created = false;
    if (out_ent) *out_ent = NULL;

    pthread_rwlock_wrlock(&r->rwlock);
    for (size_t i = 0; i < r->count; i++) {
        if (strcmp(r->entries[i]->name, name) == 0) {
            mb_stream_entry_t *existing = r->entries[i];
            pthread_rwlock_unlock(&r->rwlock);
            if (!if_not_exists) return ERR_STREAM_EXISTS;
            if (out_ent) *out_ent = existing;
            return STATUS_OK;
        }
    }

    if (r->count >= MB_ROUTER_MAX_STREAMS) {
        pthread_rwlock_unlock(&r->rwlock);
        return ERR_INTERNAL_IO;
    }

    mb_stream_entry_t *ent = cmn_calloc(1, sizeof(mb_stream_entry_t));
    if (!ent) {
        pthread_rwlock_unlock(&r->rwlock);
        return ERR_INTERNAL_IO;
    }

    cmn_snprintf(ent->name, sizeof(ent->name), "%s", name);
    ent->max_cold_bytes = (max_cold_bytes == 0) ? MB_DEFAULT_MAX_COLD_BYTES : max_cold_bytes;
    ent->stream = mb_stream_create(ent->name, mode);
    ent->cold   = mb_cold_open(r->data_dir, ent->name);

    mb_recovery_stats_t rstats;
    mb_recover_engine(r->data_dir, ent->name, ent->stream, ent->cold,
                      r->dedup, now_unix_sec(), &rstats);

    if (r->manager) {
        mb_manager_register_stream(r->manager, ent->stream, ent->cold, ent->max_cold_bytes);
    }

    r->entries[r->count++] = ent;
    persist_stream_meta(r->data_dir, ent);
    pthread_rwlock_unlock(&r->rwlock);

    if (out_ent) *out_ent = ent;
    if (out_created) *out_created = true;
    return STATUS_OK;
}

mb_stream_entry_t *mb_router_get_or_create(mb_router_t *r,
                                           const char *name,
                                           mb_stream_mode_t mode,
                                           bool auto_create,
                                           bool *out_existed) {
    if (out_existed) *out_existed = false;
    mb_stream_entry_t *existing = mb_router_find(r, name);
    if (existing) {
        if (out_existed) *out_existed = true;
        return existing;
    }
    if (!auto_create) return NULL;

    mb_stream_entry_t *ent = NULL;
    bool created = false;
    mb_status_t st = mb_router_create_stream_explicit(r, name, mode, 0, true, &ent, &created);
    if (st == STATUS_OK && ent) {
        if (out_existed) *out_existed = !created;
        return ent;
    }
    return NULL;
}

size_t mb_router_snapshot(mb_router_t *r, mb_stream_entry_t **out_list, size_t max_items) {
    pthread_rwlock_rdlock(&r->rwlock);
    size_t n = (r->count < max_items) ? r->count : max_items;
    if (n > 0 && out_list) cmn_memcpy(out_list, r->entries, n * sizeof(mb_stream_entry_t *));
    pthread_rwlock_unlock(&r->rwlock);
    return n;
}

const char *mb_router_data_dir(const mb_router_t *r) {
    return r ? r->data_dir : NULL;
}

mb_status_t mb_router_delete_stream(mb_router_t *r, const char *name) {
    if (!r || !name) return ERR_STREAM_NOT_FOUND;
    pthread_rwlock_wrlock(&r->rwlock);
    size_t idx = SIZE_MAX;
    for (size_t i = 0; i < r->count; i++) {
        if (strcmp(r->entries[i]->name, name) == 0) {
            idx = i;
            break;
        }
    }
    if (idx == SIZE_MAX) {
        pthread_rwlock_unlock(&r->rwlock);
        return ERR_STREAM_NOT_FOUND;
    }
    mb_stream_entry_t *ent = r->entries[idx];
    mb_cold_close(ent->cold);
    mb_stream_destroy(ent->stream);
    mb_cold_delete_files(r->data_dir, ent->name);
    cmn_free(ent);
    r->entries[idx] = r->entries[r->count - 1];
    r->count--;
    rewrite_stream_meta(r);
    pthread_rwlock_unlock(&r->rwlock);
    return STATUS_OK;
}
