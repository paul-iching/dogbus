#ifndef MB_RECOVERY_H
#define MB_RECOVERY_H

#include "mb_cold.h"
#include "mb_dedup.h"
#include "mb_stream.h"
#include "mb_wal.h"
#include <stddef.h>
#include <stdint.h>

typedef struct {
    uint64_t cold_recovered_msgs;
    uint64_t wal_replayed_appends;
    uint64_t wal_replayed_overwrites;
    uint64_t dedup_rebuilt_entries;
    bool     torn_write_truncated;
    uint64_t final_max_seq;
} mb_recovery_stats_t;

int mb_recover_engine(const char *data_dir,
                      const char *stream_name,
                      mb_stream_t *stream,
                      mb_cold_store_t *cold,
                      mb_dedup_table_t *dedup,
                      uint64_t server_now_sec,
                      mb_recovery_stats_t *out_stats);

#endif /* MB_RECOVERY_H */
