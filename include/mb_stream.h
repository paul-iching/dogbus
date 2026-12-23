#ifndef MB_STREAM_H
#define MB_STREAM_H

#include "mb_atomic.h"
#include "mb_dedup.h"
#include "mb_protocol.h"
#include <pthread.h>

#define MB_BATCH_FRAME_SIZE (64U * 1024U)
#define MB_SKIP_MAX_LEVEL   10
#define MB_STREAM_NAME_MAX  64

typedef enum {
    STREAM_MODE_LOOSE  = 0,
    STREAM_MODE_STRICT = 1
} mb_stream_mode_t;

typedef struct {
    uint64_t offset;
    uint32_t total_len;
    uint32_t flags;
} mb_msg_slot_t;

typedef struct __attribute__((packed)) {
    uint64_t seq;
    uint64_t msg_tm_create;
    uint8_t  msg_uuid[16];
    uint32_t crc32;
    uint32_t payload_len;
    uint8_t  payload[];
} mb_msg_record_t;

typedef struct mb_batch_frame {
    uint64_t start_seq;
    uint64_t end_seq;
    uint64_t create_max_tm;
    uint32_t msg_count;
    uint32_t tail_cursor;
    atomic_uint ref_cnt;
    uint8_t  skip_level;
    struct mb_batch_frame *skip_next[MB_SKIP_MAX_LEVEL];
    uint8_t  buf[MB_BATCH_FRAME_SIZE];
} mb_batch_frame_t;

typedef struct mb_sub_cursor {
    uint64_t consumer_id;
    uint64_t current_seq;
    bool     paused;
    struct mb_sub_cursor *next;
} mb_sub_cursor_t;

typedef struct {
    char             name[MB_STREAM_NAME_MAX];
    mb_stream_mode_t mode;
    atomic_uint_fast64_t min_seq;
    atomic_uint_fast64_t max_seq;
    atomic_uint_fast64_t total_msgs;
    atomic_uint_fast64_t total_bytes;

    pthread_spinlock_t lock;
    mb_batch_frame_t  *skip_head[MB_SKIP_MAX_LEVEL];
    mb_batch_frame_t  *skip_tail[MB_SKIP_MAX_LEVEL];
    mb_batch_frame_t  *active_frame;

    mb_sub_cursor_t   *subscribers;
} mb_stream_t;

typedef struct {
    mb_status_t status;
    bool        is_overwrite;
    bool        notify_consumers;
    uint64_t    assigned_seq;
    uint64_t    req_seq;
    uint64_t    max_seq;
    uint64_t    server_now_sec;
    uint64_t    prev_tm;
    uint32_t    prev_len;
    uint8_t     prev_uuid[16];
    uint8_t     prev_payload[65536];
} mb_pub_result_t;

typedef struct {
    mb_status_t status;
    uint64_t    actual_begin;
    uint64_t    actual_end;
    uint64_t    next_begin;
    bool        has_more;
    uint32_t    msg_count;
    size_t      used_bytes;
} mb_pull_result_t;

mb_stream_t *mb_stream_create(const char *name, mb_stream_mode_t mode);
void         mb_stream_destroy(mb_stream_t *s);

mb_status_t  mb_stream_append_loose(mb_stream_t *s,
                                    const uint8_t msg_uuid[16],
                                    uint64_t msg_tm_create,
                                    const void *payload, uint32_t payload_len,
                                    uint64_t *out_assigned_seq);
mb_status_t  mb_stream_append_locked(mb_stream_t *s,
                                     const uint8_t msg_uuid[16],
                                     uint64_t msg_tm_create,
                                     const void *payload, uint32_t payload_len,
                                     uint64_t *out_assigned_seq);

void mb_stream_publish(mb_stream_t *s, mb_dedup_table_t *dedup,
                       const uint8_t msg_uuid[16], uint64_t msg_tm_create,
                       uint64_t expected_seq, uint64_t server_now_sec,
                       const void *payload, uint32_t payload_len,
                       mb_pub_result_t *out_res);

int mb_stream_rollback_append(mb_stream_t *s, uint64_t seq);
int mb_stream_rollback_overwrite(mb_stream_t *s, uint64_t seq,
                                 const uint8_t msg_uuid[16],
                                 uint64_t msg_tm_create,
                                 const void *payload, uint32_t payload_len);
int mb_stream_copy_record(mb_stream_t *s, uint64_t seq,
                          mb_msg_record_t *out_hdr, void *payload_buf, size_t buf_cap);

void mb_stream_pull_range(mb_stream_t *s, uint64_t begin_seq, uint64_t end_seq,
                          size_t max_fetch_bytes, uint32_t max_fetch_msgs,
                          uint8_t *out_buf, size_t out_buf_cap,
                          mb_pull_result_t *out_res);

mb_sub_cursor_t *mb_stream_subscribe(mb_stream_t *s, uint64_t consumer_id,
                                     uint64_t begin_seq, mb_status_t *out_status);
void             mb_stream_unsubscribe(mb_stream_t *s, uint64_t consumer_id);

int mb_stream_poll_next(mb_stream_t *s, mb_sub_cursor_t *cur,
                        mb_msg_record_t *out_hdr, void *payload_buf, size_t buf_cap);
int mb_stream_peek_seq(mb_stream_t *s, uint64_t seq,
                       mb_msg_record_t *out_hdr, void *payload_buf, size_t buf_cap);

#endif /* MB_STREAM_H */
