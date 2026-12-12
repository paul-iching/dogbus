#ifndef MB_CRC32_H
#define MB_CRC32_H

#include <stddef.h>
#include <stdint.h>

void     mb_crc32_init(void);
uint32_t mb_crc32_compute(uint32_t crc, const void *buf, size_t len);

#endif /* MB_CRC32_H */
