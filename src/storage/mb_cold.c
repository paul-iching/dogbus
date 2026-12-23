#include "mb_cold.h"
#include "mb_crc32.h"
#include "mb_dedup.h"
#include "cmn_base.h"
#include <errno.h>

#define SLOT_FLAG_OVERFLOW 0x0001U

struct mb_cold_store {
    int                  seg_fd;
    int                  idx_fd;
    pthread_rwlock_t     rwlock;

    mb_cold_idx_entry_t *idx_entries;
    size_t               idx_count;
    size_t               idx_cap;
    uint64_t             seg_file_size;
};

static uint64_t monotonic_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)ts.tv_nsec / 1000000ULL;
}

void mb_limiter_init(mb_rate_limiter_t *rl, uint64_t rate_bytes_per_sec, uint64_t burst_bytes) {
    pthread_spin_init(&rl->lock, PTHREAD_PROCESS_PRIVATE);
    rl->rate_bytes_per_sec = rate_bytes_per_sec;
    rl->burst_bytes        = burst_bytes;
    rl->tokens             = (double)burst_bytes;
    rl->last_refill_ms     = monotonic_ms();
}

void mb_limiter_set_rate(mb_rate_limiter_t *rl, uint64_t rate_bytes_per_sec) {
    pthread_spin_lock(&rl->lock);
    rl->rate_bytes_per_sec = rate_bytes_per_sec;
    pthread_spin_unlock(&rl->lock);
}

bool mb_limiter_try_consume(mb_rate_limiter_t *rl, size_t bytes, uint32_t *out_retry_after_ms) {
    pthread_spin_lock(&rl->lock);
    uint64_t now = monotonic_ms();
    if (now > rl->last_refill_ms) {
        double elapsed_sec = (double)(now - rl->last_refill_ms) / 1000.0;
        rl->tokens += elapsed_sec * (double)rl->rate_bytes_per_sec;
        if (rl->tokens > (double)rl->burst_bytes) rl->tokens = (double)rl->burst_bytes;
        rl->last_refill_ms = now;
    }

    if (rl->tokens >= (double)bytes) {
        rl->tokens -= (double)bytes;
        pthread_spin_unlock(&rl->lock);
        return true;
    }

    double deficit = (double)bytes - rl->tokens;
    uint32_t wait_ms = (rl->rate_bytes_per_sec > 0)
                       ? (uint32_t)((deficit * 1000.0) / (double)rl->rate_bytes_per_sec) + 1
                       : 100;
    pthread_spin_unlock(&rl->lock);
    if (out_retry_after_ms) *out_retry_after_ms = wait_ms;
    return false;
}

mb_cold_store_t *mb_cold_open(const char *dir_path, const char *stream_name) {
    mkdir(dir_path, 0755);
    mb_cold_store_t *cs = cmn_calloc(1, sizeof(mb_cold_store_t));
    if (!cs) return NULL;

    char seg_path[640], idx_path[640];
    int seg_n = cmn_snprintf(seg_path, sizeof(seg_path), "%s/%s_000001.seg", dir_path, stream_name);
    int idx_n = cmn_snprintf(idx_path, sizeof(idx_path), "%s/%s_000001.idx", dir_path, stream_name);
    if (seg_n < 0 || idx_n < 0 ||
        (size_t)seg_n >= sizeof(seg_path) || (size_t)idx_n >= sizeof(idx_path)) {
        cmn_free(cs);
        return NULL;
    }

    cs->seg_fd = open(seg_path, O_CREAT | O_RDWR, 0644);
    cs->idx_fd = open(idx_path, O_CREAT | O_RDWR, 0644);
    if (cs->seg_fd < 0 || cs->idx_fd < 0) {
        cmn_free(cs);
        return NULL;
    }

    pthread_rwlock_init(&cs->rwlock, NULL);
    cs->idx_cap = 1024;
    cs->idx_entries = cmn_calloc(cs->idx_cap, sizeof(mb_cold_idx_entry_t));

    struct stat st;
    if (fstat(cs->idx_fd, &st) == 0 && st.st_size >= (off_t)sizeof(mb_cold_idx_entry_t)) {
        size_t cnt = (size_t)st.st_size / sizeof(mb_cold_idx_entry_t);
        if (cnt > cs->idx_cap) {
            cs->idx_cap = cnt * 2;
            cs->idx_entries = cmn_realloc(cs->idx_entries, cs->idx_cap * sizeof(mb_cold_idx_entry_t));
        }
        if (pread(cs->idx_fd, cs->idx_entries, cnt * sizeof(mb_cold_idx_entry_t), 0) ==
            (ssize_t)(cnt * sizeof(mb_cold_idx_entry_t))) {
            cs->idx_count = cnt;
            struct stat seg_st;
            if (fstat(cs->seg_fd, &seg_st) == 0 && seg_st.st_size > 0) {
                cs->seg_file_size = (uint64_t)seg_st.st_size;
            } else {
                for (size_t i = 0; i < cnt; i++) cs->seg_file_size += cs->idx_entries[i].byte_len;
            }
        }
    }
    return cs;
}

void mb_cold_close(mb_cold_store_t *cs) {
    if (!cs) return;
    pthread_rwlock_destroy(&cs->rwlock);
    close(cs->seg_fd);
    close(cs->idx_fd);
    cmn_free(cs->idx_entries);
    cmn_free(cs);
}

static mb_msg_record_t *extract_frame_record(mb_batch_frame_t *f, size_t idx) {
    mb_msg_slot_t *slots = (mb_msg_slot_t *)f->buf;
    if (slots[idx].flags & SLOT_FLAG_OVERFLOW) {
        mb_msg_record_t *ovf;
        cmn_memcpy(&ovf, &slots[idx].offset, sizeof(void *));
        return ovf;
    }
    return (mb_msg_record_t *)(f->buf + slots[idx].offset);
}

static void free_frame_and_overflows(mb_batch_frame_t *f) {
    mb_msg_slot_t *slots = (mb_msg_slot_t *)f->buf;
    for (uint32_t i = 0; i < f->msg_count; i++) {
        if (slots[i].flags & SLOT_FLAG_OVERFLOW) {
            void *ovf;
            cmn_memcpy(&ovf, &slots[i].offset, sizeof(void *));
            cmn_free(ovf);
        }
    }
    cmn_free(f);
}

size_t mb_cold_reconcile_stream(mb_cold_store_t *cs, mb_stream_t *s, uint64_t server_now_sec) {
    size_t reconciled_msgs = 0;

    for (;;) {
        pthread_spin_lock(&s->lock);
        mb_batch_frame_t *head = s->skip_head[0];
        if (!head || head == s->active_frame ||
            server_now_sec <= head->create_max_tm + MB_MSG_FRESH_SEC) {
            pthread_spin_unlock(&s->lock);
            break;
        }
        atomic_fetch_add_explicit(&head->ref_cnt, 1, memory_order_acquire);
        pthread_spin_unlock(&s->lock);

        size_t pack_cap = head->msg_count * 512 + MB_BATCH_FRAME_SIZE;
        uint8_t *pack_buf = cmn_alloc(pack_cap);
        size_t pack_used = 0;

        for (uint32_t i = 0; i < head->msg_count; i++) {
            mb_msg_record_t *rec = extract_frame_record(head, i);
            size_t rlen = sizeof(mb_msg_record_t) + rec->payload_len;
            if (pack_used + rlen > pack_cap) {
                pack_cap = (pack_used + rlen) * 2;
                pack_buf = cmn_realloc(pack_buf, pack_cap);
            }
            cmn_memcpy(pack_buf + pack_used, rec, rlen);
            pack_used += rlen;
        }

        pthread_rwlock_wrlock(&cs->rwlock);
        uint64_t offset = cs->seg_file_size;
        ssize_t wn = pwrite(cs->seg_fd, pack_buf, pack_used, (off_t)offset);
        if (wn == (ssize_t)pack_used) {
            cs->seg_file_size += pack_used;
            if (cs->idx_count == cs->idx_cap) {
                cs->idx_cap *= 2;
                cs->idx_entries = cmn_realloc(cs->idx_entries, cs->idx_cap * sizeof(mb_cold_idx_entry_t));
            }
            mb_cold_idx_entry_t *ent = &cs->idx_entries[cs->idx_count++];
            ent->start_seq   = head->start_seq;
            ent->end_seq     = head->end_seq;
            ent->file_offset = offset;
            ent->byte_len    = (uint32_t)pack_used;
            ent->msg_count   = head->msg_count;
            ssize_t unused = pwrite(cs->idx_fd, ent, sizeof(*ent),
                                    (off_t)((cs->idx_count - 1) * sizeof(*ent)));
            (void)unused;
            if (fdatasync(cs->seg_fd) != 0 || fdatasync(cs->idx_fd) != 0) {
                /* Keep going; recovery can still replay WAL. */
            }
        }
        pthread_rwlock_unlock(&cs->rwlock);
        cmn_free(pack_buf);

        pthread_spin_lock(&s->lock);
        if (s->skip_head[0] == head) {
            for (uint8_t lvl = 0; lvl < head->skip_level; lvl++) {
                s->skip_head[lvl] = head->skip_next[lvl];
                if (s->skip_tail[lvl] == head) s->skip_tail[lvl] = NULL;
            }
        }
        pthread_spin_unlock(&s->lock);

        reconciled_msgs += head->msg_count;
        atomic_fetch_sub_explicit(&head->ref_cnt, 1, memory_order_acq_rel);
        if (atomic_fetch_sub_explicit(&head->ref_cnt, 1, memory_order_acq_rel) == 1) {
            free_frame_and_overflows(head);
        }
    }
    return reconciled_msgs;
}

uint64_t mb_cold_enforce_retention(mb_cold_store_t *cs, mb_stream_t *s, uint64_t max_cold_bytes) {
    if (!cs || !s || max_cold_bytes == 0) return 0;

    pthread_rwlock_wrlock(&cs->rwlock);
    if (cs->seg_file_size <= max_cold_bytes || cs->idx_count <= 1) {
        pthread_rwlock_unlock(&cs->rwlock);
        return 0;
    }

    size_t drop_blocks = 0;
    uint64_t reclaimed_bytes = 0;
    while (drop_blocks + 1 < cs->idx_count &&
           (cs->seg_file_size - reclaimed_bytes) > max_cold_bytes) {
        reclaimed_bytes += cs->idx_entries[drop_blocks].byte_len;
        drop_blocks++;
    }

    if (drop_blocks == 0) {
        pthread_rwlock_unlock(&cs->rwlock);
        return 0;
    }

    uint64_t new_min_seq = cs->idx_entries[drop_blocks].start_seq;
    size_t remain = cs->idx_count - drop_blocks;
    cmn_memmove(cs->idx_entries, cs->idx_entries + drop_blocks,
                remain * sizeof(mb_cold_idx_entry_t));
    cs->idx_count = remain;

    /* Compact remaining blocks into a new segment so disk is actually reclaimed. */
    char dir_guess[8] = {0};
    (void)dir_guess;
    uint8_t *copy_buf = NULL;
    size_t copy_cap = 0;
    uint64_t new_off = 0;
    int compact_ok = 1;
    for (size_t i = 0; i < remain; i++) {
        mb_cold_idx_entry_t *ent = &cs->idx_entries[i];
        if (ent->byte_len > copy_cap) {
            copy_cap = ent->byte_len;
            copy_buf = cmn_realloc(copy_buf, copy_cap);
        }
        if (!copy_buf ||
            pread(cs->seg_fd, copy_buf, ent->byte_len, (off_t)ent->file_offset) !=
                (ssize_t)ent->byte_len ||
            pwrite(cs->seg_fd, copy_buf, ent->byte_len, (off_t)new_off) !=
                (ssize_t)ent->byte_len) {
            compact_ok = 0;
            break;
        }
        ent->file_offset = new_off;
        new_off += ent->byte_len;
    }
    cmn_free(copy_buf);
    if (compact_ok) {
        if (ftruncate(cs->seg_fd, (off_t)new_off) == 0) {
            cs->seg_file_size = new_off;
        }
        if (fdatasync(cs->seg_fd) != 0) compact_ok = 0;
    }

    if (ftruncate(cs->idx_fd, 0) == 0) {
        if (pwrite(cs->idx_fd, cs->idx_entries,
                   remain * sizeof(mb_cold_idx_entry_t), 0) !=
            (ssize_t)(remain * sizeof(mb_cold_idx_entry_t))) {
            compact_ok = 0;
        }
        if (fdatasync(cs->idx_fd) != 0) compact_ok = 0;
    }
    pthread_rwlock_unlock(&cs->rwlock);
    if (!compact_ok) return 0;

    uint64_t cur_min = atomic_load_explicit(&s->min_seq, memory_order_relaxed);
    while (new_min_seq > cur_min &&
           !atomic_compare_exchange_weak_explicit(&s->min_seq, &cur_min, new_min_seq,
                                                   memory_order_release, memory_order_relaxed)) {
    }
    return new_min_seq;
}

void mb_cold_hot_pull_range(mb_cold_store_t *cs, mb_stream_t *s,
                            mb_rate_limiter_t *limiter,
                            uint64_t begin_seq, uint64_t end_seq,
                            size_t max_fetch_bytes, uint32_t max_fetch_msgs,
                            uint8_t *out_buf, size_t out_buf_cap,
                            mb_pull_result_t *out_res,
                            uint32_t *out_retry_after_ms) {
    memset(out_res, 0, sizeof(*out_res));
    if (begin_seq == 0 || begin_seq > end_seq) {
        out_res->status = ERR_SEQ_OUT_OF_RANGE;
        return;
    }

    pthread_spin_lock(&s->lock);
    uint64_t hot_min_seq = s->skip_head[0] ? s->skip_head[0]->start_seq : UINT64_MAX;
    uint64_t max_s = atomic_load_explicit(&s->max_seq, memory_order_relaxed);
    pthread_spin_unlock(&s->lock);

    if (end_seq > max_s) end_seq = max_s;
    uint64_t cur_seq = begin_seq;
    size_t limit_bytes = (max_fetch_bytes < out_buf_cap) ? max_fetch_bytes : out_buf_cap;
    out_res->actual_begin = begin_seq;

    if (cs && cur_seq < hot_min_seq) {
        pthread_rwlock_rdlock(&cs->rwlock);
        size_t left = 0, right = cs->idx_count, found = SIZE_MAX;
        while (left < right) {
            size_t mid = left + (right - left) / 2;
            if (cs->idx_entries[mid].end_seq < cur_seq) left = mid + 1;
            else if (cs->idx_entries[mid].start_seq > cur_seq) right = mid;
            else { found = mid; break; }
        }

        while (found != SIZE_MAX && found < cs->idx_count && cur_seq <= end_seq && cur_seq < hot_min_seq) {
            mb_cold_idx_entry_t ent = cs->idx_entries[found];
            if (limiter && !mb_limiter_try_consume(limiter, ent.byte_len, out_retry_after_ms)) {
                pthread_rwlock_unlock(&cs->rwlock);
                if (out_res->msg_count == 0) {
                    out_res->status = ERR_RATE_LIMITED;
                } else {
                    out_res->status = STATUS_OK;
                    out_res->has_more = true;
                    out_res->next_begin = cur_seq;
                }
                return;
            }

            uint8_t *blk = cmn_alloc(ent.byte_len);
            ssize_t rn = pread(cs->seg_fd, blk, ent.byte_len, (off_t)ent.file_offset);
            if (rn == (ssize_t)ent.byte_len) {
                size_t off = 0;
                while (off < ent.byte_len && cur_seq <= end_seq) {
                    mb_msg_record_t *rec = (mb_msg_record_t *)(blk + off);
                    size_t rlen = sizeof(mb_msg_record_t) + rec->payload_len;
                    if (rec->seq >= cur_seq) {
                        if (out_res->msg_count > 0 &&
                            (out_res->used_bytes + rlen > limit_bytes ||
                             out_res->msg_count >= max_fetch_msgs)) {
                            out_res->has_more = true;
                            out_res->next_begin = cur_seq;
                            cmn_free(blk);
                            pthread_rwlock_unlock(&cs->rwlock);
                            out_res->status = STATUS_OK;
                            return;
                        }
                        cmn_memcpy(out_buf + out_res->used_bytes, rec, rlen);
                        out_res->used_bytes += rlen;
                        out_res->msg_count++;
                        out_res->actual_end = cur_seq;
                        cur_seq++;
                    }
                    off += rlen;
                }
            }
            cmn_free(blk);
            found++;
        }
        pthread_rwlock_unlock(&cs->rwlock);
    }

    if (cur_seq <= end_seq && !out_res->has_more) {
        mb_pull_result_t hot_res;
        mb_stream_pull_range(s, cur_seq, end_seq,
                             limit_bytes - out_res->used_bytes,
                             max_fetch_msgs - out_res->msg_count,
                             out_buf + out_res->used_bytes,
                             out_buf_cap - out_res->used_bytes,
                             &hot_res);
        if (hot_res.status == STATUS_OK) {
            out_res->used_bytes += hot_res.used_bytes;
            out_res->msg_count  += hot_res.msg_count;
            if (hot_res.msg_count > 0) out_res->actual_end = hot_res.actual_end;
            out_res->has_more   = hot_res.has_more;
            out_res->next_begin = hot_res.next_begin;
        }
    }
    out_res->status = STATUS_OK;
}

uint64_t mb_cold_disk_bytes(const mb_cold_store_t *cs) { return cs ? cs->seg_file_size : 0; }
uint32_t mb_cold_block_count(const mb_cold_store_t *cs) { return cs ? (uint32_t)cs->idx_count : 0; }

uint64_t mb_cold_max_seq(const mb_cold_store_t *cs) {
    if (!cs || cs->idx_count == 0) return 0;
    return cs->idx_entries[cs->idx_count - 1].end_seq;
}

int mb_cold_sync(mb_cold_store_t *cs) {
    if (!cs) return -1;
    if (fdatasync(cs->seg_fd) != 0) return -1;
    if (fdatasync(cs->idx_fd) != 0) return -1;
    return 0;
}

int mb_cold_delete_files(const char *dir_path, const char *stream_name) {
    char seg_path[640], idx_path[640];
    cmn_snprintf(seg_path, sizeof(seg_path), "%s/%s_000001.seg", dir_path, stream_name);
    cmn_snprintf(idx_path, sizeof(idx_path), "%s/%s_000001.idx", dir_path, stream_name);
    if (unlink(seg_path) != 0 && errno != ENOENT) return -1;
    if (unlink(idx_path) != 0 && errno != ENOENT) return -1;
    return 0;
}

static int find_cold_block(mb_cold_store_t *cs, uint64_t seq, size_t *out_idx) {
    size_t left = 0, right = cs->idx_count;
    while (left < right) {
        size_t mid = left + (right - left) / 2;
        if (cs->idx_entries[mid].end_seq < seq) left = mid + 1;
        else if (cs->idx_entries[mid].start_seq > seq) right = mid;
        else {
            *out_idx = mid;
            return 0;
        }
    }
    return -1;
}

int mb_cold_read_seq(mb_cold_store_t *cs, uint64_t seq,
                     mb_msg_record_t *out_hdr, void *payload_buf, size_t buf_cap) {
    if (!cs || seq == 0) return -1;
    pthread_rwlock_rdlock(&cs->rwlock);
    size_t found = 0;
    if (find_cold_block(cs, seq, &found) != 0) {
        pthread_rwlock_unlock(&cs->rwlock);
        return -1;
    }
    mb_cold_idx_entry_t ent = cs->idx_entries[found];
    uint8_t *blk = cmn_alloc(ent.byte_len);
    ssize_t rn = pread(cs->seg_fd, blk, ent.byte_len, (off_t)ent.file_offset);
    int rc = -1;
    if (rn == (ssize_t)ent.byte_len) {
        size_t off = 0;
        while (off < ent.byte_len) {
            mb_msg_record_t *rec = (mb_msg_record_t *)(blk + off);
            size_t rlen = sizeof(mb_msg_record_t) + rec->payload_len;
            if (rec->seq == seq) {
                if (rec->payload_len <= buf_cap) {
                    *out_hdr = *rec;
                    if (rec->payload_len > 0 && payload_buf) {
                        cmn_memcpy(payload_buf, rec->payload, rec->payload_len);
                    }
                    rc = 1;
                }
                break;
            }
            off += rlen;
        }
    }
    cmn_free(blk);
    pthread_rwlock_unlock(&cs->rwlock);
    return rc;
}

int mb_cold_overwrite(mb_cold_store_t *cs, uint64_t seq,
                      const uint8_t msg_uuid[16], uint64_t msg_tm_create,
                      const void *payload, uint32_t payload_len) {
    if (!cs || seq == 0) return -1;
    pthread_rwlock_wrlock(&cs->rwlock);
    size_t found = 0;
    if (find_cold_block(cs, seq, &found) != 0) {
        pthread_rwlock_unlock(&cs->rwlock);
        return -1;
    }
    mb_cold_idx_entry_t ent = cs->idx_entries[found];
    uint8_t *blk = cmn_alloc(ent.byte_len);
    if (!blk || pread(cs->seg_fd, blk, ent.byte_len, (off_t)ent.file_offset) != (ssize_t)ent.byte_len) {
        cmn_free(blk);
        pthread_rwlock_unlock(&cs->rwlock);
        return -1;
    }

    size_t new_cap = ent.byte_len + sizeof(mb_msg_record_t) + payload_len;
    uint8_t *out = cmn_alloc(new_cap);
    size_t used = 0;
    size_t off = 0;
    int replaced = 0;
    while (off < ent.byte_len) {
        mb_msg_record_t *rec = (mb_msg_record_t *)(blk + off);
        size_t rlen = sizeof(mb_msg_record_t) + rec->payload_len;
        if (rec->seq == seq) {
            mb_msg_record_t hdr;
            hdr.seq = seq;
            hdr.msg_tm_create = msg_tm_create;
            cmn_memcpy(hdr.msg_uuid, msg_uuid, 16);
            hdr.payload_len = payload_len;
            hdr.crc32 = mb_crc32_compute(0, payload, payload_len);
            cmn_memcpy(out + used, &hdr, sizeof(hdr));
            if (payload_len > 0 && payload) cmn_memcpy(out + used + sizeof(hdr), payload, payload_len);
            used += sizeof(hdr) + payload_len;
            replaced = 1;
        } else {
            cmn_memcpy(out + used, rec, rlen);
            used += rlen;
        }
        off += rlen;
    }
    cmn_free(blk);
    if (!replaced) {
        cmn_free(out);
        pthread_rwlock_unlock(&cs->rwlock);
        return -1;
    }

    uint64_t new_offset = cs->seg_file_size;
    if (pwrite(cs->seg_fd, out, used, (off_t)new_offset) != (ssize_t)used) {
        cmn_free(out);
        pthread_rwlock_unlock(&cs->rwlock);
        return -1;
    }
    cs->seg_file_size += used;
    cs->idx_entries[found].file_offset = new_offset;
    cs->idx_entries[found].byte_len = (uint32_t)used;
    if (pwrite(cs->idx_fd, &cs->idx_entries[found], sizeof(mb_cold_idx_entry_t),
               (off_t)(found * sizeof(mb_cold_idx_entry_t))) != (ssize_t)sizeof(mb_cold_idx_entry_t) ||
        fdatasync(cs->seg_fd) != 0 || fdatasync(cs->idx_fd) != 0) {
        cmn_free(out);
        pthread_rwlock_unlock(&cs->rwlock);
        return -1;
    }
    cmn_free(out);
    pthread_rwlock_unlock(&cs->rwlock);
    return 0;
}
