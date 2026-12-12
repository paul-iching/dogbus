#ifndef MB_WORKER_H
#define MB_WORKER_H

#include "mb_atomic.h"
#include "mb_protocol.h"
#include "mb_ringbuf.h"
#include <pthread.h>
#include <stdint.h>

#define MB_CONN_RECV_BUF_SIZE (256U * 1024U)
#define MB_WORKER_MAX_EVENTS  1024

typedef struct mb_tx_frame {
    uint8_t *data;
    size_t   total_len;
    size_t   sent_offset;
    struct mb_tx_frame *next;
} mb_tx_frame_t;

typedef struct {
    mb_tx_frame_t *head;
    mb_tx_frame_t *tail;
    size_t         queued_bytes;
} mb_tx_queue_t;

typedef struct mb_worker mb_worker_t;

typedef void (*mb_on_frame_fn)(mb_worker_t *w, uint64_t conn_id,
                               const mb_frame_header_t *hdr,
                               const uint8_t *body, void *user_ctx);

typedef void (*mb_on_close_fn)(mb_worker_t *w, uint64_t conn_id, void *user_ctx);

typedef struct {
    int            worker_id;
    int            cpu_core;
    mb_on_frame_fn on_frame;
    mb_on_close_fn on_close;
    void          *user_ctx;
} mb_worker_cfg_t;

mb_worker_t *mb_worker_create(const mb_worker_cfg_t *cfg);
void         mb_worker_destroy(mb_worker_t *w);
int          mb_worker_start(mb_worker_t *w);
void         mb_worker_stop(mb_worker_t *w);

int          mb_worker_accept_fd(mb_worker_t *w, int client_fd, uint64_t conn_id);
int          mb_worker_send_frame(mb_worker_t *w, uint64_t conn_id,
                                  const mb_frame_header_t *hdr,
                                  const void *body, bool high_prio);
void         mb_worker_close_conn(mb_worker_t *w, uint64_t conn_id);

#endif /* MB_WORKER_H */
