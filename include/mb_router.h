#ifndef MB_ROUTER_H
#define MB_ROUTER_H

#include "mb_cold.h"
#include "mb_dedup.h"
#include "mb_manager.h"
#include "mb_stream.h"
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define MB_ROUTER_MAX_STREAMS 256
#define MB_DEFAULT_MAX_COLD_BYTES (256ULL * 1024ULL * 1024ULL)

typedef struct {
    char             name[MB_STREAM_NAME_MAX];
    mb_stream_t     *stream;
    mb_cold_store_t *cold;
    uint64_t         max_cold_bytes;
} mb_stream_entry_t;

typedef struct mb_router mb_router_t;

mb_router_t *mb_router_create(const char *data_dir,
                              mb_dedup_table_t *dedup,
                              mb_server_manager_t *manager);
void         mb_router_destroy(mb_router_t *r);

mb_status_t  mb_router_create_stream_explicit(mb_router_t *r,
                                              const char *name,
                                              mb_stream_mode_t mode,
                                              uint64_t max_cold_bytes,
                                              bool if_not_exists,
                                              mb_stream_entry_t **out_ent,
                                              bool *out_created);

mb_stream_entry_t *mb_router_get_or_create(mb_router_t *r,
                                           const char *name,
                                           mb_stream_mode_t mode,
                                           bool auto_create,
                                           bool *out_existed);

mb_stream_entry_t *mb_router_find(mb_router_t *r, const char *name);
size_t             mb_router_snapshot(mb_router_t *r, mb_stream_entry_t **out_list, size_t max_items);
mb_status_t        mb_router_delete_stream(mb_router_t *r, const char *name);
const char        *mb_router_data_dir(const mb_router_t *r);

#endif /* MB_ROUTER_H */
