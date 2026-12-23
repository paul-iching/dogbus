cmake_minimum_required(VERSION 3.16)
project(msgbus C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

set(SANITIZE "none" CACHE STRING "Enable sanitizers: none, asan, tsan")
add_compile_options(-Wall -Wextra -Werror -Wno-unused-parameter -D_GNU_SOURCE)

if(SANITIZE STREQUAL "asan")
    add_compile_options(-O1 -g -fno-omit-frame-pointer -fsanitize=address,undefined)
    add_link_options(-fsanitize=address,undefined)
elseif(SANITIZE STREQUAL "tsan")
    add_compile_options(-O1 -g -fno-omit-frame-pointer -fsanitize=thread)
    add_link_options(-fsanitize=thread)
else()
    add_compile_options(-O2 -g)
endif()

find_package(Threads REQUIRED)
include_directories(${CMAKE_SOURCE_DIR}/include ${CMAKE_SOURCE_DIR}/pkg/include)

# pkg common library
set(CMN_PKG_SRCS
    pkg/src/cmn_array.c
    pkg/src/cmn_base.c
    pkg/src/cmn_daemon.c
    pkg/src/cmn_event.c
    pkg/src/cmn_hash.c
    pkg/src/cmn_log.c
    pkg/src/cmn_metric.c
    pkg/src/cmn_pidfile.c
    pkg/src/cmn_rbuf.c
    pkg/src/cmn_ring.c
    pkg/src/cmn_shm.c
    pkg/src/cmn_sock.c
    pkg/src/cmn_timewheel.c
    pkg/src/mon_proc.c
    pkg/src/sms_bucket.c
)
find_library(JSONC_LIB json-c)
if(JSONC_LIB)
    list(APPEND CMN_PKG_SRCS pkg/src/cmn_conf.c)
endif()

add_library(cmn_pkg STATIC ${CMN_PKG_SRCS})
target_compile_options(cmn_pkg PRIVATE -Wno-error)
if(JSONC_LIB)
    target_link_libraries(cmn_pkg PUBLIC ${JSONC_LIB} Threads::Threads)
else()
    target_link_libraries(cmn_pkg PUBLIC Threads::Threads)
endif()

add_library(mb_core STATIC
    src/core/mb_ringbuf.c
    src/core/mb_hazard.c
    src/core/mb_crc32.c
)
target_link_libraries(mb_core PUBLIC cmn_pkg Threads::Threads)

add_library(mb_engine STATIC
    src/net/mb_protocol.c
    src/net/mb_worker.c
    src/stream/mb_stream.c
    src/stream/mb_dedup.c
    src/stream/mb_ingest_pull.c
    src/stream/mb_router.c
    src/stream/mb_consumer.c
    src/storage/mb_wal.c
    src/storage/mb_cold.c
    src/storage/mb_recovery.c
    src/manager/mb_manager.c
)
target_link_libraries(mb_engine PUBLIC mb_core Threads::Threads)

add_library(mb_client_sdk STATIC
    src/client/mb_client.c
)
target_link_libraries(mb_client_sdk PUBLIC mb_engine mb_core Threads::Threads)

add_executable(msgbusd src/main.c)
target_link_libraries(msgbusd PRIVATE mb_engine mb_core Threads::Threads)

add_executable(mb_cli tools/mb_cli.c)
target_link_libraries(mb_cli PRIVATE mb_engine mb_core Threads::Threads)

add_executable(mb_exporter tools/mb_exporter.c)
target_link_libraries(mb_exporter PRIVATE mb_engine mb_core Threads::Threads)

add_executable(mb_bench tools/mb_bench.c)
target_link_libraries(mb_bench PRIVATE mb_client_sdk mb_engine mb_core Threads::Threads)

enable_testing()
foreach(t test_sprint0 test_sprint1 test_sprint2 test_sprint3 test_sprint4 test_regressions)
    add_executable(${t} tests/${t}.c)
    target_link_libraries(${t} PRIVATE mb_engine mb_core Threads::Threads)
    add_test(NAME ${t} COMMAND ${t})
endforeach()

foreach(e2e test_e2e_network test_chaos test_admin_stream test_gaps_1_5)
    add_executable(${e2e} tests/${e2e}.c)
    target_link_libraries(${e2e} PRIVATE mb_client_sdk mb_engine mb_core Threads::Threads)
    add_test(NAME ${e2e} COMMAND ${e2e})
endforeach()
