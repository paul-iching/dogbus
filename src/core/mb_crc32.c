#include "mb_crc32.h"
#include "cmn_base.h"

static uint32_t crc32_table[256];
static bool crc32_initialized = false;

void mb_crc32_init(void) {
    if (crc32_initialized) return;
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int k = 0; k < 8; k++) {
            c = (c & 1) ? (0xEDB88320U ^ (c >> 1)) : (c >> 1);
        }
        crc32_table[i] = c;
    }
    crc32_initialized = true;
}

uint32_t mb_crc32_compute(uint32_t crc, const void *buf, size_t len) {
    if (!crc32_initialized) mb_crc32_init();
    const uint8_t *p = (const uint8_t *)buf;
    crc = ~crc;
    for (size_t i = 0; i < len; i++) {
        crc = crc32_table[(crc ^ p[i]) & 0xFF] ^ (crc >> 8);
    }
    return ~crc;
}
