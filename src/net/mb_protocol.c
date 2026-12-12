#include "mb_protocol.h"
#include "cmn_base.h"

static inline uint16_t read_be16(const uint8_t *p) { uint16_t v; cmn_memcpy(&v, p, 2); return be16toh(v); }
static inline uint64_t read_be64(const uint8_t *p) { uint64_t v; cmn_memcpy(&v, p, 8); return be64toh(v); }
static inline void write_be16(uint8_t *p, uint16_t v) { uint16_t be = htobe16(v); cmn_memcpy(p, &be, 2); }
static inline void write_be64(uint8_t *p, uint64_t v) { uint64_t be = htobe64(v); cmn_memcpy(p, &be, 8); }

void mb_encode_header(uint8_t dst[MB_FRAME_HEADER_SIZE], const mb_frame_header_t *hdr) {
    write_be16(dst + 0, hdr->magic ? hdr->magic : MB_PROTO_MAGIC);
    dst[2] = hdr->version ? hdr->version : MB_PROTO_VERSION;
    dst[3] = hdr->opcode;
    write_be16(dst + 4, hdr->flags);
    write_be16(dst + 6, hdr->status);
    write_be64(dst + 8, hdr->req_id);
    write_be64(dst + 16, hdr->body_len);
}

int mb_decode_header(const uint8_t src[MB_FRAME_HEADER_SIZE], mb_frame_header_t *out_hdr) {
    uint16_t magic = read_be16(src + 0);
    uint8_t version = src[2];
    if (magic != MB_PROTO_MAGIC || version != MB_PROTO_VERSION) return -1;
    uint64_t body_len = read_be64(src + 16);
    if (body_len > MB_MAX_FRAME_BODY) return -1;
    out_hdr->magic    = magic;
    out_hdr->version  = version;
    out_hdr->opcode   = src[3];
    out_hdr->flags    = read_be16(src + 4);
    out_hdr->status   = read_be16(src + 6);
    out_hdr->req_id   = read_be64(src + 8);
    out_hdr->body_len = body_len;
    return 0;
}

void mb_parser_init(mb_frame_parser_t *parser) {
    memset(parser, 0, sizeof(*parser));
    parser->state = PARSE_NEED_HEADER;
}

int mb_parser_feed(mb_frame_parser_t *parser,
                   const uint8_t *buf, size_t buf_len,
                   size_t *consumed_bytes,
                   mb_frame_header_t *out_hdr,
                   const uint8_t **out_body_ptr) {
    *consumed_bytes = 0;
    if (parser->state == PARSE_ERROR) return -1;

    if (parser->state == PARSE_NEED_HEADER) {
        if (buf_len < MB_FRAME_HEADER_SIZE) return 0;
        if (mb_decode_header(buf, &parser->current_hdr) != 0) {
            parser->state = PARSE_ERROR;
            return -1;
        }
        parser->state = PARSE_NEED_BODY;
    }

    size_t total_frame_len = MB_FRAME_HEADER_SIZE + (size_t)parser->current_hdr.body_len;
    if (buf_len < total_frame_len) return 0;

    *out_hdr = parser->current_hdr;
    *out_body_ptr = (parser->current_hdr.body_len > 0) ? (buf + MB_FRAME_HEADER_SIZE) : NULL;
    *consumed_bytes = total_frame_len;
    parser->state = PARSE_NEED_HEADER;
    return 1;
}
