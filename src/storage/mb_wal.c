#include "mb_wal.h"
#include "mb_crc32.h"
#include "cmn_base.h"

#define MB_WAL_MAGIC 0x57414C31U

struct mb_wal {
    int             fd;
    char            file_path[512];
    pthread_mutex_t lock;

    uint8_t        *write_buf;
    size_t          buf_cap;
    size_t          buf_used;

    atomic_uint_fast64_t next_lsn;
    atomic_uint_fast64_t flushed_lsn;
    atomic_size_t        pending_bytes;
};

mb_wal_t *mb_wal_open(const char *dir_path, size_t buf_capacity) {
    mkdir(dir_path, 0755);
    mb_wal_t *wal = cmn_calloc(1, sizeof(mb_wal_t));
    if (!wal) return NULL;

    int path_n = cmn_snprintf(wal->file_path, sizeof(wal->file_path), "%s/wal_000001.log", dir_path);
    if (path_n < 0 || (size_t)path_n >= sizeof(wal->file_path)) {
        cmn_free(wal);
        return NULL;
    }
    wal->fd = open(wal->file_path, O_CREAT | O_RDWR | O_APPEND, 0644);
    if (wal->fd < 0) {
        cmn_free(wal);
        return NULL;
    }

    wal->buf_cap = (buf_capacity >= 65536) ? buf_capacity : (4U * 1024U * 1024U);
    wal->buf_cap = MB_ALIGN_UP(wal->buf_cap, MB_CACHE_LINE_SIZE);
    wal->write_buf = aligned_alloc(MB_CACHE_LINE_SIZE, wal->buf_cap);
    if (!wal->write_buf) {
        close(wal->fd);
        cmn_free(wal);
        return NULL;
    }
    pthread_mutex_init(&wal->lock, NULL);

    uint64_t max_lsn = 0;
    struct stat st;
    if (fstat(wal->fd, &st) == 0 && st.st_size > 0) {
        off_t off = 0;
        off_t file_size = st.st_size;
        while (off < file_size) {
            mb_wal_header_t hdr;
            if (off + (off_t)sizeof(hdr) > file_size ||
                pread(wal->fd, &hdr, sizeof(hdr), off) != (ssize_t)sizeof(hdr) ||
                hdr.magic != MB_WAL_MAGIC) {
                break;
            }
            size_t rec_total = sizeof(hdr) + hdr.stream_len + hdr.payload_len;
            if (off + (off_t)rec_total > file_size) break;
            if (hdr.lsn > max_lsn) max_lsn = hdr.lsn;
            off += (off_t)rec_total;
        }
    }

    atomic_init(&wal->next_lsn, max_lsn + 1);
    atomic_init(&wal->flushed_lsn, max_lsn);
    atomic_init(&wal->pending_bytes, 0);
    return wal;
}

void mb_wal_close(mb_wal_t *wal) {
    if (!wal) return;
    mb_wal_flush(wal);
    pthread_mutex_destroy(&wal->lock);
    close(wal->fd);
    cmn_free(wal->write_buf);
    cmn_free(wal);
}

static int flush_locked(mb_wal_t *wal) {
    if (wal->buf_used == 0) return 0;
    size_t written = 0;
    while (written < wal->buf_used) {
        ssize_t n = write(wal->fd, wal->write_buf + written, wal->buf_used - written);
        if (n <= 0) return -1;
        written += (size_t)n;
    }
    if (fdatasync(wal->fd) != 0) return -1;

    wal->buf_used = 0;
    uint64_t latest = atomic_load_explicit(&wal->next_lsn, memory_order_relaxed) - 1;
    atomic_store_explicit(&wal->flushed_lsn, latest, memory_order_release);
    atomic_store_explicit(&wal->pending_bytes, 0, memory_order_release);
    return 0;
}

int mb_wal_append(mb_wal_t *wal, mb_wal_rec_type_t type,
                  const char *stream_name, uint64_t seq,
                  const uint8_t msg_uuid[16], uint64_t msg_tm_create,
                  const void *payload, uint32_t payload_len,
                  uint64_t *out_lsn) {
    size_t s_len = cmn_strlen(stream_name);
    if (s_len > 255) s_len = 255;
    size_t total = sizeof(mb_wal_header_t) + s_len + payload_len;

    pthread_mutex_lock(&wal->lock);
    if (wal->buf_used + total > wal->buf_cap) {
        if (flush_locked(wal) != 0) {
            pthread_mutex_unlock(&wal->lock);
            return -1;
        }
    }

    uint64_t lsn = atomic_fetch_add_explicit(&wal->next_lsn, 1, memory_order_relaxed);
    mb_wal_header_t hdr = {
        .magic         = MB_WAL_MAGIC,
        .crc32         = 0,
        .rec_type      = (uint8_t)type,
        .stream_len    = (uint8_t)s_len,
        .reserved      = 0,
        .payload_len   = payload_len,
        .lsn           = lsn,
        .seq           = seq,
        .msg_tm_create = msg_tm_create
    };
    cmn_memcpy(hdr.msg_uuid, msg_uuid, 16);

    uint8_t *dst = wal->write_buf + wal->buf_used;
    uint8_t *tmp = NULL;
    if (total > wal->buf_cap) {
        tmp = cmn_alloc(total);
        if (!tmp) {
            pthread_mutex_unlock(&wal->lock);
            return -1;
        }
        dst = tmp;
    }
    cmn_memcpy(dst, &hdr, sizeof(hdr));
    cmn_memcpy(dst + sizeof(hdr), stream_name, s_len);
    if (payload_len > 0 && payload) cmn_memcpy(dst + sizeof(hdr) + s_len, payload, payload_len);

    uint32_t crc = mb_crc32_compute(0, dst + offsetof(mb_wal_header_t, rec_type),
                                    total - offsetof(mb_wal_header_t, rec_type));
    cmn_memcpy(dst + offsetof(mb_wal_header_t, crc32), &crc, sizeof(crc));

    if (tmp) {
        size_t written = 0;
        while (written < total) {
            ssize_t n = write(wal->fd, tmp + written, total - written);
            if (n <= 0) {
                cmn_free(tmp);
                pthread_mutex_unlock(&wal->lock);
                return -1;
            }
            written += (size_t)n;
        }
        cmn_free(tmp);
        if (fdatasync(wal->fd) != 0) {
            pthread_mutex_unlock(&wal->lock);
            return -1;
        }
        atomic_store_explicit(&wal->flushed_lsn, lsn, memory_order_release);
        pthread_mutex_unlock(&wal->lock);
        if (out_lsn) *out_lsn = lsn;
        return 0;
    }

    wal->buf_used += total;
    atomic_fetch_add_explicit(&wal->pending_bytes, total, memory_order_release);
    pthread_mutex_unlock(&wal->lock);

    if (out_lsn) *out_lsn = lsn;
    return 0;
}

int mb_wal_append_durable(mb_wal_t *wal, mb_wal_rec_type_t type,
                          const char *stream_name, uint64_t seq,
                          const uint8_t msg_uuid[16], uint64_t msg_tm_create,
                          const void *payload, uint32_t payload_len,
                          uint64_t *out_lsn) {
    if (mb_wal_append(wal, type, stream_name, seq, msg_uuid, msg_tm_create,
                      payload, payload_len, out_lsn) != 0) {
        return -1;
    }
    return mb_wal_flush(wal);
}

int mb_wal_flush(mb_wal_t *wal) {
    pthread_mutex_lock(&wal->lock);
    int rc = flush_locked(wal);
    pthread_mutex_unlock(&wal->lock);
    return rc;
}

int mb_wal_checkpoint(mb_wal_t *wal, mb_wal_keep_fn keep, void *ctx) {
    if (!wal || !keep) return -1;
    pthread_mutex_lock(&wal->lock);
    if (flush_locked(wal) != 0) {
        pthread_mutex_unlock(&wal->lock);
        return -1;
    }

    struct stat st;
    if (fstat(wal->fd, &st) != 0) {
        pthread_mutex_unlock(&wal->lock);
        return -1;
    }
    if (st.st_size == 0) {
        pthread_mutex_unlock(&wal->lock);
        return 0;
    }

    char tmp_path[560];
    int n = cmn_snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", wal->file_path);
    if (n < 0 || (size_t)n >= sizeof(tmp_path)) {
        pthread_mutex_unlock(&wal->lock);
        return -1;
    }
    int tfd = open(tmp_path, O_CREAT | O_TRUNC | O_WRONLY, 0644);
    if (tfd < 0) {
        pthread_mutex_unlock(&wal->lock);
        return -1;
    }

    off_t off = 0;
    off_t file_size = st.st_size;
    uint64_t max_kept_lsn = 0;
    int rc = 0;
    while (off < file_size) {
        mb_wal_header_t hdr;
        if (off + (off_t)sizeof(hdr) > file_size ||
            pread(wal->fd, &hdr, sizeof(hdr), off) != (ssize_t)sizeof(hdr) ||
            hdr.magic != MB_WAL_MAGIC) {
            break;
        }
        size_t rec_total = sizeof(hdr) + hdr.stream_len + hdr.payload_len;
        if (off + (off_t)rec_total > file_size) break;
        uint8_t *rec = cmn_alloc(rec_total);
        if (!rec || pread(wal->fd, rec, rec_total, off) != (ssize_t)rec_total) {
            cmn_free(rec);
            rc = -1;
            break;
        }
        char sname[256];
        uint8_t slen = hdr.stream_len;
        cmn_memcpy(sname, rec + sizeof(hdr), slen);
        sname[slen] = '\0';
        if (keep(sname, slen, hdr.rec_type, hdr.seq, ctx)) {
            size_t written = 0;
            while (written < rec_total) {
                ssize_t wn = write(tfd, rec + written, rec_total - written);
                if (wn <= 0) {
                    rc = -1;
                    break;
                }
                written += (size_t)wn;
            }
            if (hdr.lsn > max_kept_lsn) max_kept_lsn = hdr.lsn;
        }
        cmn_free(rec);
        if (rc != 0) break;
        off += (off_t)rec_total;
    }

    if (rc == 0 && fdatasync(tfd) != 0) rc = -1;
    close(tfd);
    if (rc != 0) {
        if (unlink(tmp_path) != 0) { /* ignore */ }
        pthread_mutex_unlock(&wal->lock);
        return -1;
    }
    if (rename(tmp_path, wal->file_path) != 0) {
        if (unlink(tmp_path) != 0) { /* ignore */ }
        pthread_mutex_unlock(&wal->lock);
        return -1;
    }
    close(wal->fd);
    wal->fd = open(wal->file_path, O_CREAT | O_RDWR | O_APPEND, 0644);
    if (wal->fd < 0) {
        pthread_mutex_unlock(&wal->lock);
        return -1;
    }
    atomic_store_explicit(&wal->flushed_lsn,
                          atomic_load_explicit(&wal->next_lsn, memory_order_relaxed) - 1,
                          memory_order_release);
    (void)max_kept_lsn;
    pthread_mutex_unlock(&wal->lock);
    return 0;
}

uint64_t mb_wal_flushed_lsn(const mb_wal_t *wal) {
    return atomic_load_explicit(&wal->flushed_lsn, memory_order_acquire);
}

uint64_t mb_wal_next_lsn(const mb_wal_t *wal) {
    return atomic_load_explicit(&wal->next_lsn, memory_order_acquire);
}

size_t mb_wal_pending_bytes(const mb_wal_t *wal) {
    return atomic_load_explicit(&wal->pending_bytes, memory_order_acquire);
}
