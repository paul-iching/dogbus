#ifndef MB_WAL_H
#define MB_WAL_H

#include "mb_atomic.h"
#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

typedef enum {
    WAL_REC_APPEND    = 1,
    WAL_REC_OVERWRITE = 2
} mb_wal_rec_type_t;

typedef struct __attribute__((packed)) {
    uint32_t magic;
    uint32_t crc32;
    uint8_t  rec_type;
    uint8_t  stream_len;
    uint16_t reserved;
    uint32_t payload_len;
    uint64_t lsn;
    uint64_t seq;
    uint64_t msg_tm_create;
    uint8_t  msg_uuid[16];
} mb_wal_header_t;

typedef struct mb_wal mb_wal_t;

mb_wal_t *mb_wal_open(const char *dir_path, size_t buf_capacity);
void      mb_wal_close(mb_wal_t *wal);

int       mb_wal_append(mb_wal_t *wal, mb_wal_rec_type_t type,
                        const char *stream_name, uint64_t seq,
                        const uint8_t msg_uuid[16], uint64_t msg_tm_create,
                        const void *payload, uint32_t payload_len,
                        uint64_t *out_lsn);
int       mb_wal_append_durable(mb_wal_t *wal, mb_wal_rec_type_t type,
                                const char *stream_name, uint64_t seq,
                                const uint8_t msg_uuid[16], uint64_t msg_tm_create,
                                const void *payload, uint32_t payload_len,
                                uint64_t *out_lsn);
int       mb_wal_flush(mb_wal_t *wal);

typedef bool (*mb_wal_keep_fn)(const char *stream_name, uint8_t stream_len,
                               uint8_t rec_type, uint64_t seq, void *ctx);
int       mb_wal_checkpoint(mb_wal_t *wal, mb_wal_keep_fn keep, void *ctx);

uint64_t  mb_wal_flushed_lsn(const mb_wal_t *wal);
uint64_t  mb_wal_next_lsn(const mb_wal_t *wal);
size_t    mb_wal_pending_bytes(const mb_wal_t *wal);

#endif /* MB_WAL_H */
