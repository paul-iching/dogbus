#ifndef __CMN_TIMEWHEEL_H
#define __CMN_TIMEWHEEL_H

#include "cmn.h"
#include "cmn_queue.h"

/*
 * 时间轮（Time Wheel）— 秒精度通用定时器
 *
 * 设计：单级时间轮 + rounds 计数
 *   - 每 tick 推进一格（1 秒），当前槽中 rounds==0 的任务立即触发，
 *     rounds>0 的任务自减 rounds 后留在原槽，等待下一轮。
 *   - 定时精度：1 秒；最大延迟：不限（由 rounds 字段承载超过一圈的轮次）。
 *   - 默认槽数 TW_DEFAULT_SLOTS（3600），可自定义。
 *
 * 线程安全：add / cancel / tick 均持内部互斥锁；
 *           回调在锁外触发，避免死锁。
 *
 * 使用方式（自动模式）：
 *   struct tw *tw = tw_create(0);
 *   tw_start(tw);
 *   tw_id_t id = tw_add(tw, 30, my_cb, my_arg);
 *   ...
 *   tw_stop(tw);
 *   tw_destroy(&tw);
 *
 * 使用方式（手动 tick 模式）：
 *   struct tw *tw = tw_create(0);
 *   tw_id_t id = tw_add(tw, 5, my_cb, my_arg);
 *   // 每秒调用一次
 *   tw_tick(tw);
 */

/* 定时回调函数类型 */
typedef void (*tw_cb_t)(void *arg);

/* 定时任务 ID；TW_INVALID_ID 表示错误 */
typedef uint64_t tw_id_t;
#define TW_INVALID_ID  UINT64_MAX

/* 默认槽数：3600 格，对应 1 小时 */
#define TW_DEFAULT_SLOTS  3600u

/* 单个定时任务 */
struct tw_task {
    tw_id_t              id;       /* 唯一 ID */
    uint32_t             rounds;   /* 剩余完整圈数（0 = 本圈触发） */
    tw_cb_t              cb;       /* 到期回调 */
    void                *arg;      /* 回调参数 */
    TAILQ_ENTRY(tw_task) entry;    /* 槽链表节点 */
};

TAILQ_HEAD(tw_slot_head, tw_task);

/* 时间轮主体 */
struct tw {
    uint32_t             num_slots; /* 槽数量 */
    uint32_t             cur;       /* 当前槽下标 */
    uint64_t             next_id;   /* 任务 ID 单调递增计数器 */
    volatile bool        running;   /* 后台线程运行标志 */
    pthread_mutex_t      lock;      /* 全局互斥锁 */
    pthread_t            thread;    /* 后台自动 tick 线程 */
    struct tw_slot_head *slots;     /* 槽数组（长度 num_slots） */
};

/*
 * tw_create  — 创建时间轮
 *   num_slots: 槽数，传 0 使用默认值 TW_DEFAULT_SLOTS
 *   返回新建的 tw 指针，失败返回 NULL
 */
struct tw *tw_create(uint32_t num_slots);

/*
 * tw_destroy — 销毁时间轮（会先停止后台线程，释放所有未触发任务）
 */
void tw_destroy(struct tw **tw);

/*
 * tw_add — 添加定时任务
 *   delay_sec: 延迟秒数（>= 1）
 *   cb:        到期回调
 *   arg:       传给回调的参数
 *   返回任务 ID，失败返回 TW_INVALID_ID
 */
tw_id_t tw_add(struct tw *tw, uint32_t delay_sec, tw_cb_t cb, void *arg);

/*
 * tw_cancel — 取消定时任务
 *   返回 CMN_OK 成功，CMN_ERROR 未找到
 */
int tw_cancel(struct tw *tw, tw_id_t id);

/*
 * tw_tick — 手动推进一个时间刻（1 秒），触发所有到期任务
 *   自动模式下由后台线程调用；手动模式下由调用方每秒调用一次
 */
void tw_tick(struct tw *tw);

/*
 * tw_start — 启动后台线程（每秒自动 tick）
 *   返回 CMN_OK / CMN_ERROR
 */
int tw_start(struct tw *tw);

/*
 * tw_stop — 停止后台线程（阻塞等待线程退出）
 */
void tw_stop(struct tw *tw);

#endif /* __CMN_TIMEWHEEL_H */
