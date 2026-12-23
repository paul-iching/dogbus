#include "mb_stream.h"
#include "mb_dedup.h"
#include "mb_crc32.h"
#include "cmn_base.h"

#define SLOT_FLAG_OVERFLOW 0x0001U

static bool is_uuid_zero(const uint8_t uuid[16]) {
    uint64_t a, b;
    cmn_memcpy(&a, uuid, 8);
    cmn_memcpy(&b, uuid + 8, 8);
    return (a | b) == 0;
}

static mb_status_t overwrite_in_place_locked(mb_stream_t *s, uint64_t orig_seq,
                                             const uint8_t msg_uuid[16],
                                             uint64_t msg_tm_create,
                                             const void *payload, uint32_t payload_len) {
    mb_batch_frame_t *cur = NULL;
    for (int lvl = MB_SKIP_MAX_LEVEL - 1; lvl >= 0; lvl--) {
        mb_batch_frame_t *next = cur ? cur->skip_next[lvl] : s->skip_head[lvl];
        while (next && next->start_seq <= orig_seq) {
            cur = next;
            next = cur->skip_next[lvl];
        }
    }
    if (!cur || orig_seq < cur->start_seq || orig_seq > cur->end_seq) {
        return ERR_SEQ_OUT_OF_RANGE;
    }

    size_t idx = (size_t)(orig_seq - cur->start_seq);
    mb_msg_slot_t *slots = (mb_msg_slot_t *)cur->buf;
    size_t new_rec_bytes = sizeof(mb_msg_record_t) + payload_len;

    if (new_rec_bytes <= slots[idx].total_len && !(slots[idx].flags & SLOT_FLAG_OVERFLOW)) {
        mb_msg_record_t *rec = (mb_msg_record_t *)(cur->buf + slots[idx].offset);
        rec->msg_tm_create = msg_tm_create;
        rec->payload_len   = payload_len;
        if (payload_len > 0 && payload) cmn_memcpy(rec->payload, payload, payload_len);
        rec->crc32 = mb_crc32_compute(0, rec->payload, payload_len);
    } else {
        mb_msg_record_t *ovf = cmn_alloc(new_rec_bytes);
        if (!ovf) return ERR_INTERNAL_IO;

        ovf->seq           = orig_seq;
        ovf->msg_tm_create = msg_tm_create;
        cmn_memcpy(ovf->msg_uuid, msg_uuid, 16);
        ovf->payload_len   = payload_len;
        if (payload_len > 0 && payload) cmn_memcpy(ovf->payload, payload, payload_len);
        ovf->crc32 = mb_crc32_compute(0, ovf->payload, payload_len);

        if (slots[idx].flags & SLOT_FLAG_OVERFLOW) {
            void *old_ovf;
            cmn_memcpy(&old_ovf, &slots[idx].offset, sizeof(void *));
            cmn_free(old_ovf);
        }
        cmn_memcpy(&slots[idx].offset, &ovf, sizeof(void *));
        slots[idx].total_len = (uint32_t)new_rec_bytes;
        slots[idx].flags    |= SLOT_FLAG_OVERFLOW;
    }

    if (msg_tm_create > cur->create_max_tm) cur->create_max_tm = msg_tm_create;
    return STATUS_OK;
}

static mb_msg_record_t *get_slot_record(mb_batch_frame_t *f, size_t idx) {
    mb_msg_slot_t *slots = (mb_msg_slot_t *)f->buf;
    if (slots[idx].flags & SLOT_FLAG_OVERFLOW) {
        mb_msg_record_t *ovf;
        cmn_memcpy(&ovf, &slots[idx].offset, sizeof(void *));
        return ovf;
    }
    return (mb_msg_record_t *)(f->buf + slots[idx].offset);
}

void mb_stream_publish(mb_stream_t *s, mb_dedup_table_t *dedup,
                       const uint8_t msg_uuid[16], uint64_t msg_tm_create,
                       uint64_t expected_seq, uint64_t server_now_sec,
                       const void *payload, uint32_t payload_len,
                       mb_pub_result_t *out_res) {
    memset(out_res, 0, sizeof(*out_res));
    out_res->server_now_sec = server_now_sec;

    if (!msg_uuid || is_uuid_zero(msg_uuid)) {
        out_res->status = ERR_INVALID_UUID;
        return;
    }

    uint64_t min_valid_tm = (server_now_sec > MB_MSG_FRESH_SEC)
                            ? (server_now_sec - MB_MSG_FRESH_SEC) : 0;
    uint64_t max_valid_tm = server_now_sec + MB_MSG_FUTURE_MAX_SEC;
    if (msg_tm_create < min_valid_tm || msg_tm_create > max_valid_tm) {
        out_res->status = ERR_MSG_EXPIRED;
        out_res->max_seq = atomic_load_explicit(&s->max_seq, memory_order_acquire);
        return;
    }

    pthread_spin_lock(&s->lock);
    uint64_t cur_max = atomic_load_explicit(&s->max_seq, memory_order_relaxed);
    uint64_t next_seq = cur_max + 1;

    uint64_t orig_seq = 0;
    bool hit = mb_dedup_upsert(dedup, s->name, msg_uuid, server_now_sec, next_seq, &orig_seq);
    if (hit) {
        mb_batch_frame_t *cur = NULL;
        for (int lvl = MB_SKIP_MAX_LEVEL - 1; lvl >= 0; lvl--) {
            mb_batch_frame_t *next = cur ? cur->skip_next[lvl] : s->skip_head[lvl];
            while (next && next->start_seq <= orig_seq) {
                cur = next;
                next = cur->skip_next[lvl];
            }
        }
        if (cur && orig_seq >= cur->start_seq && orig_seq <= cur->end_seq) {
            size_t idx = (size_t)(orig_seq - cur->start_seq);
            mb_msg_record_t *old = get_slot_record(cur, idx);
            out_res->prev_tm = old->msg_tm_create;
            out_res->prev_len = old->payload_len;
            cmn_memcpy(out_res->prev_uuid, old->msg_uuid, 16);
            if (old->payload_len > 0 && old->payload_len <= sizeof(out_res->prev_payload)) {
                cmn_memcpy(out_res->prev_payload, old->payload, old->payload_len);
            }
        }
        mb_status_t ow_st = overwrite_in_place_locked(s, orig_seq, msg_uuid,
                                                      msg_tm_create, payload, payload_len);
        bool need_notify = false;
        for (mb_sub_cursor_t *c = s->subscribers; c != NULL; c = c->next) {
            if (c->current_seq > orig_seq) {
                need_notify = true;
                break;
            }
        }
        pthread_spin_unlock(&s->lock);

        out_res->status           = ow_st;
        out_res->is_overwrite     = (ow_st == STATUS_OK);
        out_res->notify_consumers = need_notify;
        out_res->assigned_seq     = orig_seq;
        out_res->max_seq          = cur_max;
        return;
    }

    if (s->mode == STREAM_MODE_STRICT && expected_seq != next_seq) {
        mb_dedup_remove(dedup, s->name, msg_uuid);
        pthread_spin_unlock(&s->lock);

        out_res->status  = (expected_seq > next_seq) ? ERR_SEQ_GAP : ERR_SEQ_STALE;
        out_res->req_seq = expected_seq;
        out_res->max_seq = cur_max;
        return;
    }

    uint64_t assigned = 0;
    mb_status_t st = mb_stream_append_locked(s, msg_uuid, msg_tm_create,
                                             payload, payload_len, &assigned);
    if (st != STATUS_OK) {
        mb_dedup_remove(dedup, s->name, msg_uuid);
        pthread_spin_unlock(&s->lock);
        out_res->status = st;
        return;
    }
    mb_dedup_set_seq(dedup, s->name, msg_uuid, assigned);
    pthread_spin_unlock(&s->lock);

    out_res->status       = STATUS_OK;
    out_res->assigned_seq = assigned;
    out_res->max_seq      = assigned;
}

void mb_stream_pull_range(mb_stream_t *s, uint64_t begin_seq, uint64_t end_seq,
                          size_t max_fetch_bytes, uint32_t max_fetch_msgs,
                          uint8_t *out_buf, size_t out_buf_cap,
                          mb_pull_result_t *out_res) {
    memset(out_res, 0, sizeof(*out_res));
    if (begin_seq == 0 || begin_seq > end_seq) {
        out_res->status = ERR_SEQ_OUT_OF_RANGE;
        return;
    }

    pthread_spin_lock(&s->lock);
    uint64_t min_s = atomic_load_explicit(&s->min_seq, memory_order_relaxed);
    uint64_t max_s = atomic_load_explicit(&s->max_seq, memory_order_relaxed);
    if (min_s == 0 || begin_seq < min_s || begin_seq > max_s) {
        pthread_spin_unlock(&s->lock);
        out_res->status = ERR_SEQ_OUT_OF_RANGE;
        out_res->actual_begin = min_s;
        return;
    }
    if (end_seq > max_s) end_seq = max_s;

    mb_batch_frame_t *f = NULL;
    for (int lvl = MB_SKIP_MAX_LEVEL - 1; lvl >= 0; lvl--) {
        mb_batch_frame_t *next = f ? f->skip_next[lvl] : s->skip_head[lvl];
        while (next && next->start_seq <= begin_seq) {
            f = next;
            next = f->skip_next[lvl];
        }
    }
    if (f) atomic_fetch_add_explicit(&f->ref_cnt, 1, memory_order_acquire);
    pthread_spin_unlock(&s->lock);

    uint64_t cur_seq = begin_seq;
    size_t limit_bytes = (max_fetch_bytes < out_buf_cap) ? max_fetch_bytes : out_buf_cap;
    out_res->actual_begin = begin_seq;

    while (f && cur_seq <= end_seq) {
        size_t idx = (size_t)(cur_seq - f->start_seq);
        mb_msg_record_t *rec = get_slot_record(f, idx);
        size_t rec_total = sizeof(mb_msg_record_t) + rec->payload_len;

        if (out_res->msg_count > 0 &&
            (out_res->used_bytes + rec_total > limit_bytes ||
             out_res->msg_count >= max_fetch_msgs)) {
            out_res->has_more   = true;
            out_res->next_begin = cur_seq;
            break;
        }

        cmn_memcpy(out_buf + out_res->used_bytes, rec, rec_total);
        out_res->used_bytes += rec_total;
        out_res->msg_count++;
        out_res->actual_end = cur_seq;
        cur_seq++;

        if (cur_seq > f->end_seq && cur_seq <= end_seq) {
            pthread_spin_lock(&s->lock);
            mb_batch_frame_t *next_f = f->skip_next[0];
            if (next_f) atomic_fetch_add_explicit(&next_f->ref_cnt, 1, memory_order_acquire);
            pthread_spin_unlock(&s->lock);

            if (atomic_fetch_sub_explicit(&f->ref_cnt, 1, memory_order_acq_rel) == 1) cmn_free(f);
            f = next_f;
        }
    }

    if (f && atomic_fetch_sub_explicit(&f->ref_cnt, 1, memory_order_acq_rel) == 1) cmn_free(f);
    out_res->status = STATUS_OK;
}
