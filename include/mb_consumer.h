#ifndef MB_CONSUMER_H
#define MB_CONSUMER_H

#include "mb_protocol.h"
#include <stdbool.h>
#include <stdint.h>

#define MB_CONSUMER_NAME_MAX 64
#define MB_CONSUMER_MAX      1024
#define MB_NACK_DLQ_LIMIT    5

typedef struct {
    char     stream[64];
    char     name[MB_CONSUMER_NAME_MAX];
    char     group[MB_CONSUMER_NAME_MAX];
    uint64_t acked_seq;
    uint64_t deliver_seq;
    uint32_t nack_count;
    uint64_t nack_seq;
    uint64_t owner_conn;
    bool     in_use;
} mb_durable_consumer_t;

typedef struct mb_consumer_store mb_consumer_store_t;

mb_consumer_store_t *mb_consumer_store_open(const char *data_dir);
void                 mb_consumer_store_close(mb_consumer_store_t *st);

mb_durable_consumer_t *mb_consumer_attach(mb_consumer_store_t *st,
                                          const char *stream,
                                          const char *name,
                                          const char *group,
                                          uint64_t begin_seq,
                                          uint64_t min_seq,
                                          uint64_t max_seq,
                                          uint64_t conn_id);
void mb_consumer_detach(mb_consumer_store_t *st, uint64_t conn_id);

mb_status_t mb_consumer_ack(mb_consumer_store_t *st, const char *stream,
                            const char *name, uint64_t seq, uint64_t conn_id);
mb_status_t mb_consumer_nack(mb_consumer_store_t *st, const char *stream,
                             const char *name, uint64_t seq, uint64_t conn_id,
                             bool *out_to_dlq);

bool mb_consumer_copy_by_conn(mb_consumer_store_t *st, uint64_t conn_id,
                              const char *stream, mb_durable_consumer_t *out);
void mb_consumer_mark_delivered(mb_consumer_store_t *st, const char *stream,
                                const char *name, uint64_t seq);
bool mb_consumer_group_should_deliver(mb_consumer_store_t *st,
                                      const mb_durable_consumer_t *c);

#endif /* MB_CONSUMER_H */
