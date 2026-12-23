#ifndef MB_PROTOCOL_H
#define MB_PROTOCOL_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#define MB_PROTO_MAGIC       0x4D42U /* "MB" */
#define MB_PROTO_VERSION     0x01U
#define MB_FRAME_HEADER_SIZE 24U
#define MB_MAX_FRAME_BODY    (16U * 1024U * 1024U)

typedef enum {
    OP_PING               = 0x01,
    OP_PONG               = 0x02,
    OP_FLOW_CTRL          = 0x03,
    OP_CREATE_STREAM_REQ  = 0x04,
    OP_CREATE_STREAM_RESP = 0x05,
    OP_AUTH_REQ           = 0x06,
    OP_AUTH_RESP          = 0x07,
    OP_DELETE_STREAM_REQ  = 0x08,
    OP_DELETE_STREAM_RESP = 0x09,
    OP_PUB_REQ            = 0x10,
    OP_PUB_RESP           = 0x11,
    OP_SUB_REQ            = 0x20,
    OP_SUB_RESP           = 0x21,
    OP_PUSH_MSG           = 0x22,
    OP_MSG_UPDATED        = 0x23,
    OP_STATS_NOTIFY       = 0x24,
    OP_QUERY_MAX_REQ      = 0x30,
    OP_QUERY_MAX_RESP     = 0x31,
    OP_PULL_REQ           = 0x32,
    OP_PULL_RESP          = 0x33,
    OP_ACK_REQ            = 0x34,
    OP_ACK_RESP           = 0x35,
    OP_NACK_REQ           = 0x36,
    OP_NACK_RESP          = 0x37,
    OP_ADMIN_METRICS_REQ  = 0x40,
    OP_ADMIN_METRICS_RESP = 0x41
} mb_opcode_t;

enum {
    FLAG_STRICT     = 0x0001,
    FLAG_OVERWRITE  = 0x0002,
    FLAG_HAS_MORE   = 0x0004,
    FLAG_COMPRESSED = 0x0008,
    FLAG_HIGH_PRIO  = 0x0010
};

typedef enum {
    STATUS_OK               = 0x0000,
    ERR_INVALID_UUID        = 0x0101,
    ERR_MSG_EXPIRED         = 0x0102,
    ERR_SEQ_GAP             = 0x0103,
    ERR_SEQ_STALE           = 0x0104,
    ERR_STREAM_NOT_FOUND    = 0x0105,
    ERR_STREAM_EXISTS       = 0x0106,
    ERR_UNAUTHENTICATED     = 0x0107,
    ERR_FORBIDDEN           = 0x0108,
    ERR_SEQ_OUT_OF_RANGE    = 0x0201,
    ERR_PULL_IN_FLIGHT      = 0x0202,
    ERR_RATE_LIMITED        = 0x0203,
    ERR_INTERNAL_IO         = 0x0500
} mb_status_t;

typedef struct {
    uint16_t magic;
    uint8_t  version;
    uint8_t  opcode;
    uint16_t flags;
    uint16_t status;
    uint64_t req_id;
    uint64_t body_len;
} mb_frame_header_t;

typedef enum {
    PARSE_NEED_HEADER = 0,
    PARSE_NEED_BODY   = 1,
    PARSE_ERROR       = -1
} mb_parse_state_t;

typedef struct {
    mb_parse_state_t  state;
    mb_frame_header_t current_hdr;
} mb_frame_parser_t;

void mb_encode_header(uint8_t dst[MB_FRAME_HEADER_SIZE], const mb_frame_header_t *hdr);
int  mb_decode_header(const uint8_t src[MB_FRAME_HEADER_SIZE], mb_frame_header_t *out_hdr);

void mb_parser_init(mb_frame_parser_t *parser);
int  mb_parser_feed(mb_frame_parser_t *parser,
                    const uint8_t *buf, size_t buf_len,
                    size_t *consumed_bytes,
                    mb_frame_header_t *out_hdr,
                    const uint8_t **out_body_ptr);

#endif /* MB_PROTOCOL_H */
