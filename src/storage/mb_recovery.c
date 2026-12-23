#include "mb_recovery.h"
#include "mb_crc32.h"
#include "cmn_base.h"

#define MB_WAL_MAGIC 0x57414C31U

static uint64_t load_cold_index_boundary(const char *dir_path, const char *stream_name,
                                         mb_stream_t *stream, uint64_t *out_msgs) {
    char idx_path[640];
    int idx_n = cmn_snprintf(idx_path, sizeof(idx_path), "%s/%s_000001.idx", dir_path, stream_name);
    if (idx_n < 0 || (size_t)idx_n >= sizeof(idx_path)) {
        *out_msgs = 0;
        return 0;
    }
    int fd = open(idx_path, O_RDONLY);
    if (fd < 0) {
        *out_msgs = 0;
        return 0;
    }

    struct stat st;
    if (fstat(fd, &st) != 0 || st.st_size < (off_t)sizeof(mb_cold_idx_entry_t)) {
        close(fd);
        *out_msgs = 0;
        return 0;
    }

    size_t count = (size_t)st.st_size / sizeof(mb_cold_idx_entry_t);
    mb_cold_idx_entry_t *entries = cmn_alloc(count * sizeof(mb_cold_idx_entry_t));
    if (!entries) {
        close(fd);
        return 0;
    }

    ssize_t rn = pread(fd, entries, count * sizeof(mb_cold_idx_entry_t), 0);
    close(fd);
    if (rn != (ssize_t)(count * sizeof(mb_cold_idx_entry_t))) {
        cmn_free(entries);
        return 0;
    }

    uint64_t first_seq = entries[0].start_seq;
    uint64_t last_seq  = entries[count - 1].end_seq;
    uint64_t total_m   = 0;
    for (size_t i = 0; i < count; i++) total_m += entries[i].msg_count;

    atomic_store_explicit(&stream->min_seq, first_seq, memory_order_relaxed);
    atomic_store_explicit(&stream->max_seq, last_seq, memory_order_relaxed);
    atomic_store_explicit(&stream->total_msgs, total_m, memory_order_relaxed);

    cmn_free(entries);
    *out_msgs = total_m;
    return last_seq;
}

int mb_recover_engine(const char *data_dir,
                      const char *stream_name,
                      mb_stream_t *stream,
                      mb_cold_store_t *cold,
                      mb_dedup_table_t *dedup,
                      uint64_t server_now_sec,
                      mb_recovery_stats_t *out_stats) {
    (void)cold;
    memset(out_stats, 0, sizeof(*out_stats));

    uint64_t cold_max_seq = load_cold_index_boundary(data_dir, stream_name, stream,
                                                     &out_stats->cold_recovered_msgs);

    char wal_path[640];
    int wal_n = cmn_snprintf(wal_path, sizeof(wal_path), "%s/wal_000001.log", data_dir);
    if (wal_n < 0 || (size_t)wal_n >= sizeof(wal_path)) {
        out_stats->final_max_seq = cold_max_seq;
        return 0;
    }
    int fd = open(wal_path, O_RDWR);
    if (fd < 0) {
        out_stats->final_max_seq = cold_max_seq;
        return 0;
    }

    struct stat st;
    if (fstat(fd, &st) != 0 || st.st_size == 0) {
        close(fd);
        out_stats->final_max_seq = cold_max_seq;
        return 0;
    }

    off_t file_size = st.st_size;
    off_t valid_offset = 0;
    uint64_t dedup_cutoff = (server_now_sec > MB_DEDUP_TTL_SEC)
                            ? (server_now_sec - MB_DEDUP_TTL_SEC) : 0;

    while (valid_offset < file_size) {
        mb_wal_header_t hdr;
        if (valid_offset + (off_t)sizeof(hdr) > file_size ||
            pread(fd, &hdr, sizeof(hdr), valid_offset) != (ssize_t)sizeof(hdr) ||
            hdr.magic != MB_WAL_MAGIC) {
            out_stats->torn_write_truncated = true;
            break;
        }

        size_t rec_total = sizeof(hdr) + hdr.stream_len + hdr.payload_len;
        if (valid_offset + (off_t)rec_total > file_size) {
            out_stats->torn_write_truncated = true;
            break;
        }

        uint8_t *rec_buf = cmn_alloc(rec_total);
        if (!rec_buf) {
            close(fd);
            return -1;
        }
        if (pread(fd, rec_buf, rec_total, valid_offset) != (ssize_t)rec_total) {
            cmn_free(rec_buf);
            out_stats->torn_write_truncated = true;
            break;
        }

        uint32_t calc_crc = mb_crc32_compute(
            0, rec_buf + offsetof(mb_wal_header_t, rec_type),
            rec_total - offsetof(mb_wal_header_t, rec_type));
        if (calc_crc != hdr.crc32) {
            cmn_free(rec_buf);
            out_stats->torn_write_truncated = true;
            break;
        }

        const char *rec_stream = (const char *)(rec_buf + sizeof(hdr));
        const uint8_t *payload = rec_buf + sizeof(hdr) + hdr.stream_len;

        if (cmn_strlen(stream_name) == hdr.stream_len &&
            cmn_memcmp(rec_stream, stream_name, hdr.stream_len) == 0) {

            if (dedup && hdr.msg_tm_create >= dedup_cutoff) {
                uint64_t dummy_orig = 0;
                if (!mb_dedup_upsert(dedup, stream_name, hdr.msg_uuid, hdr.msg_tm_create,
                                     hdr.seq, &dummy_orig)) {
                    out_stats->dedup_rebuilt_entries++;
                }
            }

            if (hdr.rec_type == WAL_REC_APPEND && hdr.seq > cold_max_seq) {
                uint64_t assigned = 0;
                mb_stream_append_loose(stream, hdr.msg_uuid, hdr.msg_tm_create,
                                       payload, hdr.payload_len, &assigned);
                out_stats->wal_replayed_appends++;
            } else if (hdr.rec_type == WAL_REC_OVERWRITE) {
                if (hdr.seq > cold_max_seq) {
                    mb_pub_result_t ow_res;
                    mb_stream_publish(stream, dedup, hdr.msg_uuid, hdr.msg_tm_create,
                                      hdr.seq, hdr.msg_tm_create, payload, hdr.payload_len, &ow_res);
                    out_stats->wal_replayed_overwrites++;
                } else if (cold) {
                    if (mb_cold_overwrite(cold, hdr.seq, hdr.msg_uuid, hdr.msg_tm_create,
                                          payload, hdr.payload_len) == 0) {
                        out_stats->wal_replayed_overwrites++;
                    }
                }
            }
        }

        cmn_free(rec_buf);
        valid_offset += (off_t)rec_total;
    }

    if (out_stats->torn_write_truncated && valid_offset < file_size) {
        int trc = ftruncate(fd, valid_offset);
        (void)trc;
    }

    close(fd);
    out_stats->final_max_seq = atomic_load_explicit(&stream->max_seq, memory_order_acquire);
    return 0;
}
