#include "mb_stream.h"
#include "mb_crc32.h"
#include "cmn_base.h"

#define SLOT_FLAG_OVERFLOW 0x0001U

static uint8_t random_skip_level(void) {
    static _Thread_local uint32_t seed = 0x12345678U;
    uint8_t lvl = 1;
    while (lvl < MB_SKIP_MAX_LEVEL) {
        seed = seed * 1664525U + 1013904223U;
        if ((seed & 0x3U) != 0) break;
        lvl++;
    }
    return lvl;
}

static mb_batch_frame_t *alloc_batch_frame(uint64_t start_seq) {
    mb_batch_frame_t *f = aligned_alloc(MB_CACHE_LINE_SIZE,
                                        MB_ALIGN_UP(sizeof(mb_batch_frame_t), MB_CACHE_LINE_SIZE));
    if (!f) return NULL;
    memset(f, 0, sizeof(mb_batch_frame_t));
    f->start_seq   = start_seq;
    f->end_seq     = start_seq - 1;
    f->tail_cursor = MB_BATCH_FRAME_SIZE;
    f->skip_level  = random_skip_level();
    atomic_init(&f->ref_cnt, 1);
    return f;
}

static void release_batch_frame(mb_batch_frame_t *f) {
    if (f && atomic_fetch_sub_explicit(&f->ref_cnt, 1, memory_order_acq_rel) == 1) {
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
}

static void skiplist_append_tail(mb_stream_t *s, mb_batch_frame_t *f) {
    for (uint8_t i = 0; i < f->skip_level; i++) {
        if (s->skip_tail[i]) s->skip_tail[i]->skip_next[i] = f;
        else s->skip_head[i] = f;
        s->skip_tail[i] = f;
    }
}

static mb_batch_frame_t *skiplist_find_frame(mb_stream_t *s, uint64_t target_seq) {
    mb_batch_frame_t *cur = NULL;
    for (int lvl = MB_SKIP_MAX_LEVEL - 1; lvl >= 0; lvl--) {
        mb_batch_frame_t *next = cur ? cur->skip_next[lvl] : s->skip_head[lvl];
        while (next && next->start_seq <= target_seq) {
            cur = next;
            next = cur->skip_next[lvl];
        }
    }
    if (cur && target_seq >= cur->start_seq && target_seq <= cur->end_seq) {
        atomic_fetch_add_explicit(&cur->ref_cnt, 1, memory_order_acquire);
        return cur;
    }
    return NULL;
}

mb_stream_t *mb_stream_create(const char *name, mb_stream_mode_t mode) {
    mb_stream_t *s = cmn_calloc(1, sizeof(mb_stream_t));
    if (!s) return NULL;
    cmn_snprintf(s->name, sizeof(s->name), "%s", name);
    s->mode = mode;
    atomic_init(&s->min_seq, 0);
    atomic_init(&s->max_seq, 0);
    atomic_init(&s->total_msgs, 0);
    atomic_init(&s->total_bytes, 0);
    pthread_spin_init(&s->lock, PTHREAD_PROCESS_PRIVATE);
    return s;
}

void mb_stream_destroy(mb_stream_t *s) {
    if (!s) return;
    mb_batch_frame_t *cur = s->skip_head[0];
    while (cur) {
        mb_batch_frame_t *nxt = cur->skip_next[0];
        release_batch_frame(cur);
        cur = nxt;
    }
    mb_sub_cursor_t *sub = s->subscribers;
    while (sub) {
        mb_sub_cursor_t *nxt = sub->next;
        cmn_free(sub);
        sub = nxt;
    }
    pthread_spin_destroy(&s->lock);
    cmn_free(s);
}

mb_status_t mb_stream_append_loose(mb_stream_t *s,
                                   const uint8_t msg_uuid[16],
                                   uint64_t msg_tm_create,
                                   const void *payload, uint32_t payload_len,
                                   uint64_t *out_assigned_seq) {
    size_t rec_bytes = sizeof(mb_msg_record_t) + payload_len;
    size_t slot_bytes = sizeof(mb_msg_slot_t);
    if (rec_bytes + slot_bytes > MB_BATCH_FRAME_SIZE) return ERR_INTERNAL_IO;

    pthread_spin_lock(&s->lock);
    uint64_t next_seq = atomic_load_explicit(&s->max_seq, memory_order_relaxed) + 1;

    mb_batch_frame_t *f = s->active_frame;
    size_t header_used = f ? ((size_t)(f->msg_count + 1) * slot_bytes) : 0;

    if (!f || f->tail_cursor < header_used + rec_bytes) {
        f = alloc_batch_frame(next_seq);
        if (!f) {
            pthread_spin_unlock(&s->lock);
            return ERR_INTERNAL_IO;
        }
        skiplist_append_tail(s, f);
        s->active_frame = f;
    }

    f->tail_cursor -= (uint32_t)rec_bytes;
    mb_msg_record_t *rec = (mb_msg_record_t *)(f->buf + f->tail_cursor);
    rec->seq           = next_seq;
    rec->msg_tm_create = msg_tm_create;
    cmn_memcpy(rec->msg_uuid, msg_uuid, 16);
    rec->payload_len   = payload_len;
    if (payload_len > 0 && payload) cmn_memcpy(rec->payload, payload, payload_len);
    rec->crc32 = mb_crc32_compute(0, rec->payload, payload_len);

    mb_msg_slot_t *slots = (mb_msg_slot_t *)f->buf;
    slots[f->msg_count].offset    = f->tail_cursor;
    slots[f->msg_count].total_len = (uint32_t)rec_bytes;
    slots[f->msg_count].flags     = 0;

    f->msg_count++;
    f->end_seq = next_seq;
    if (msg_tm_create > f->create_max_tm) f->create_max_tm = msg_tm_create;

    if (atomic_load_explicit(&s->min_seq, memory_order_relaxed) == 0) {
        atomic_store_explicit(&s->min_seq, 1, memory_order_relaxed);
    }
    atomic_store_explicit(&s->max_seq, next_seq, memory_order_release);
    atomic_fetch_add_explicit(&s->total_msgs, 1, memory_order_relaxed);
    atomic_fetch_add_explicit(&s->total_bytes, payload_len, memory_order_relaxed);
    pthread_spin_unlock(&s->lock);

    if (out_assigned_seq) *out_assigned_seq = next_seq;
    return STATUS_OK;
}

mb_sub_cursor_t *mb_stream_subscribe(mb_stream_t *s, uint64_t consumer_id,
                                    uint64_t begin_seq, mb_status_t *out_status) {
    pthread_spin_lock(&s->lock);
    uint64_t min_s = atomic_load_explicit(&s->min_seq, memory_order_relaxed);
    uint64_t max_s = atomic_load_explicit(&s->max_seq, memory_order_relaxed);

    uint64_t resolved_seq = begin_seq;
    if (begin_seq == 0) {
        resolved_seq = max_s + 1;
    } else if (begin_seq == UINT64_MAX) {
        resolved_seq = (min_s > 0) ? min_s : 1;
    } else if (min_s > 0 && begin_seq < min_s) {
        pthread_spin_unlock(&s->lock);
        if (out_status) *out_status = ERR_SEQ_OUT_OF_RANGE;
        return NULL;
    }

    mb_sub_cursor_t *cur = cmn_calloc(1, sizeof(mb_sub_cursor_t));
    if (!cur) {
        pthread_spin_unlock(&s->lock);
        if (out_status) *out_status = ERR_INTERNAL_IO;
        return NULL;
    }
    cur->consumer_id = consumer_id;
    cur->current_seq = resolved_seq;
    cur->next = s->subscribers;
    s->subscribers = cur;
    pthread_spin_unlock(&s->lock);

    if (out_status) *out_status = STATUS_OK;
    return cur;
}

void mb_stream_unsubscribe(mb_stream_t *s, uint64_t consumer_id) {
    pthread_spin_lock(&s->lock);
    mb_sub_cursor_t **pp = &s->subscribers;
    while (*pp) {
        if ((*pp)->consumer_id == consumer_id) {
            mb_sub_cursor_t *del = *pp;
            *pp = del->next;
            cmn_free(del);
            break;
        }
        pp = &(*pp)->next;
    }
    pthread_spin_unlock(&s->lock);
}

int mb_stream_poll_next(mb_stream_t *s, mb_sub_cursor_t *cur,
                       mb_msg_record_t *out_hdr, void *payload_buf, size_t buf_cap) {
    if (!s || !cur || cur->paused) return 0;

    uint64_t max_s = atomic_load_explicit(&s->max_seq, memory_order_acquire);
    if (cur->current_seq > max_s) return 0;

    pthread_spin_lock(&s->lock);
    mb_batch_frame_t *f = skiplist_find_frame(s, cur->current_seq);
    pthread_spin_unlock(&s->lock);
    if (!f) return -1;

    size_t idx = (size_t)(cur->current_seq - f->start_seq);
    mb_msg_slot_t *slots = (mb_msg_slot_t *)f->buf;
    mb_msg_record_t *rec;
    if (slots[idx].flags & SLOT_FLAG_OVERFLOW) {
        cmn_memcpy(&rec, &slots[idx].offset, sizeof(void *));
    } else {
        rec = (mb_msg_record_t *)(f->buf + slots[idx].offset);
    }

    if (rec->payload_len > buf_cap) {
        release_batch_frame(f);
        return -1;
    }

    *out_hdr = *rec;
    if (rec->payload_len > 0 && payload_buf) cmn_memcpy(payload_buf, rec->payload, rec->payload_len);
    cur->current_seq++;
    release_batch_frame(f);
    return 1;
}
