#include "mb_stream.h"
#include "mb_dedup.h"
#include "mb_crc32.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

int main(void) {
    mb_crc32_init();
    mb_stream_t *s = mb_stream_create("strict.orders", STREAM_MODE_STRICT);
    mb_dedup_table_t *dedup = mb_dedup_create(1024);

    uint64_t T = 1700001000ULL;
    mb_pub_result_t res;

    uint8_t zero_uuid[16] = {0};
    mb_stream_publish(s, dedup, zero_uuid, T, 1, T, "bad", 3, &res);
    assert(res.status == ERR_INVALID_UUID);

    uint8_t u1[16] = {1};
    mb_stream_publish(s, dedup, u1, T - 301, 1, T, "old", 3, &res);
    assert(res.status == ERR_MSG_EXPIRED && res.server_now_sec == T);

    mb_stream_publish(s, dedup, u1, T - 300, 1, T, "v1-initial", 10, &res);
    assert(res.status == STATUS_OK && res.assigned_seq == 1 && !res.is_overwrite);

    uint8_t u4[16] = {4};
    mb_stream_publish(s, dedup, u4, T, 4, T, "gap-msg", 7, &res);
    assert(res.status == ERR_SEQ_GAP && res.req_seq == 4 && res.max_seq == 1);

    uint8_t u2[16] = {2}, u3[16] = {3};
    mb_stream_publish(s, dedup, u2, T, 2, T, "msg-2", 5, &res);
    assert(res.status == STATUS_OK && res.assigned_seq == 2);
    mb_stream_publish(s, dedup, u3, T, 3, T, "msg-3", 5, &res);
    assert(res.status == STATUS_OK && res.assigned_seq == 3);

    mb_status_t sub_st;
    mb_sub_cursor_t *cur = mb_stream_subscribe(s, 99, 1, &sub_st);
    mb_msg_record_t rhdr;
    char tmp[64];
    assert(mb_stream_poll_next(s, cur, &rhdr, tmp, sizeof(tmp)) == 1 && rhdr.seq == 1);

    const char *v2_payload = "v2-updated-longer-payload-content";
    mb_stream_publish(s, dedup, u1, T + 120, 1, T + 120,
                      v2_payload, (uint32_t)strlen(v2_payload), &res);
    assert(res.status == STATUS_OK && res.is_overwrite && res.assigned_seq == 1);
    assert(res.notify_consumers == true && atomic_load(&s->max_seq) == 3);

    uint8_t pull_buf[4096];
    mb_pull_result_t pres;
    mb_stream_pull_range(s, 1, 3, 4096, 2, pull_buf, sizeof(pull_buf), &pres);
    assert(pres.status == STATUS_OK && pres.actual_begin == 1 && pres.actual_end == 2);
    assert(pres.has_more == true && pres.next_begin == 3 && pres.msg_count == 2);

    mb_msg_record_t *first_rec = (mb_msg_record_t *)pull_buf;
    assert(first_rec->seq == 1 && first_rec->payload_len == strlen(v2_payload));
    assert(memcmp(first_rec->payload, v2_payload, strlen(v2_payload)) == 0);

    mb_stream_publish(s, dedup, u1, T + 3721, 4, T + 3721, "reused-after-1h", 15, &res);
    assert(res.status == STATUS_OK && !res.is_overwrite && res.assigned_seq == 4);

    mb_stream_unsubscribe(s, 99);
    mb_dedup_destroy(dedup);
    mb_stream_destroy(s);
    printf("[PASS] Sprint 2 4-stage funnel, 1h UUID overwrite & strict gap verified\n");
    return 0;
}
