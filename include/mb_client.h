#ifndef MB_CLIENT_H
#define MB_CLIENT_H

#include "mb_protocol.h"
#include "mb_stream.h"
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef enum {
    CONS_STATE_CATCH_UP    = 0,
    CONS_STATE_LIVE_PUSH   = 1,
    CONS_STATE_GAP_HEALING = 2
} mb_cons_state_t;

typedef void (*mb_on_deliver_fn)(uint64_t seq, const uint8_t msg_uuid[16],
                                 uint64_t msg_tm_create,
                                 const void *payload, uint32_t payload_len,
                                 bool is_overwrite_sync, void *ctx);

typedef struct mb_client mb_client_t;

mb_client_t *mb_client_connect(const char *host, int port);
mb_client_t *mb_client_connect_auth(const char *host, int port, const char *token);
void         mb_client_close(mb_client_t *cli);

int          mb_client_subscribe_durable(mb_client_t *cli, const char *stream_name,
                                         const char *consumer_name, const char *group_name,
                                         uint64_t begin_seq, uint32_t stats_interval_ms,
                                         mb_on_deliver_fn cb, void *cb_ctx);
void         mb_client_set_auto_ack(mb_client_t *cli, bool enabled);
mb_status_t  mb_client_ack(mb_client_t *cli, const char *stream_name,
                           const char *consumer_name, uint64_t seq);
mb_status_t  mb_client_nack(mb_client_t *cli, const char *stream_name,
                            const char *consumer_name, uint64_t seq);
mb_status_t  mb_client_delete_stream(mb_client_t *cli, const char *stream_name);

mb_status_t  mb_client_create_stream(mb_client_t *cli,
                                     const char *stream_name,
                                     mb_stream_mode_t mode,
                                     uint64_t max_cold_bytes,
                                     bool if_not_exists,
                                     bool *out_created,
                                     uint64_t *out_min_seq,
                                     uint64_t *out_max_seq);

int          mb_client_subscribe(mb_client_t *cli, const char *stream_name,
                                 uint64_t begin_seq, uint32_t stats_interval_ms,
                                 mb_on_deliver_fn cb, void *cb_ctx);

mb_status_t  mb_client_publish(mb_client_t *cli, const char *stream_name,
                               const uint8_t msg_uuid[16], uint64_t msg_tm_create,
                               uint64_t expected_seq,
                               const void *payload, uint32_t payload_len,
                               uint64_t *out_assigned_seq, uint64_t *out_max_seq);

uint64_t        mb_client_expected_seq(const mb_client_t *cli);
mb_cons_state_t mb_client_state(const mb_client_t *cli);

#endif /* MB_CLIENT_H */
