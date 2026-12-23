#ifndef MB_ATOMIC_H
#define MB_ATOMIC_H

#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>
#include <stdbool.h>

#define MB_CACHE_LINE_SIZE 64
#define MB_CACHE_ALIGNED __attribute__((aligned(MB_CACHE_LINE_SIZE)))
#define MB_ALIGN_UP(n, a) (((n) + ((a) - 1)) & ~((size_t)(a) - 1))

#if defined(__x86_64__) || defined(_M_X64)
#define mb_cpu_relax() __builtin_ia32_pause()
#elif defined(__aarch64__)
#define mb_cpu_relax() __asm__ __volatile__("yield" ::: "memory")
#else
#define mb_cpu_relax() atomic_thread_fence(memory_order_seq_cst)
#endif

#define mb_likely(x)   __builtin_expect(!!(x), 1)
#define mb_unlikely(x) __builtin_expect(!!(x), 0)

#endif /* MB_ATOMIC_H */
