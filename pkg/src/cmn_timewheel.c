#include "cmn_base.h"
#include "cmn_log.h"
#include "cmn_timewheel.h"

/*
 * 后台线程：每秒调用一次 tw_tick()，使用 CLOCK_MONOTONIC 绝对时间避免漂移。
 */
static void *
tw_thread_fn(void *arg)
{
    struct tw      *tw = (struct tw *)arg;
    struct timespec next;

    clock_gettime(CLOCK_MONOTONIC, &next);

    while (tw->running) {
        next.tv_sec += 1;
        clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &next, NULL);

        if (tw->running)
            tw_tick(tw);
    }

    return NULL;
}

struct tw *
tw_create(uint32_t num_slots)
{
    struct tw *tw;
    uint32_t   i;

    if (num_slots == 0)
        num_slots = TW_DEFAULT_SLOTS;

    tw = cmn_zalloc(sizeof(*tw));
    if (tw == NULL) {
        log_error("tw_create: out of memory for tw struct");
        return NULL;
    }

    tw->slots = cmn_calloc(num_slots, sizeof(struct tw_slot_head));
    if (tw->slots == NULL) {
        log_error("tw_create: out of memory for slots array (n=%u)", num_slots);
        cmn_free(tw);
        return NULL;
    }

    for (i = 0; i < num_slots; i++)
        TAILQ_INIT(&tw->slots[i]);

    tw->num_slots = num_slots;
    tw->cur       = 0;
    tw->next_id   = 1;
    tw->running   = false;
    pthread_mutex_init(&tw->lock, NULL);

    log_info("tw_create: time wheel created, slots=%u", num_slots);
    return tw;
}

void
tw_destroy(struct tw **tw_ptr)
{
    struct tw      *tw;
    struct tw_task *t, *tmp;
    uint32_t        i;

    if (tw_ptr == NULL || *tw_ptr == NULL) {
        log_warn("tw_destroy: called with NULL pointer");
        return;
    }

    tw = *tw_ptr;

    /* 先停止后台线程，再清理资源 */
    tw_stop(tw);

    pthread_mutex_lock(&tw->lock);

    for (i = 0; i < tw->num_slots; i++) {
        TAILQ_FOREACH_SAFE(t, &tw->slots[i], entry, tmp) {
            TAILQ_REMOVE(&tw->slots[i], t, entry);
            cmn_free(t);
        }
    }

    pthread_mutex_unlock(&tw->lock);
    pthread_mutex_destroy(&tw->lock);

    cmn_free(tw->slots);
    cmn_free(*tw_ptr);
    /* cmn_free 宏已将 *tw_ptr 置为 NULL */
}

/*
 * 计算定时任务落在哪个槽，以及需要经历多少完整圈数。
 *
 * 推导：
 *   slot   = (cur + delay) % N
 *   第一次到达该槽需要的 tick 数 = delay % N（若为 0 则为 N）
 *   rounds = (delay - first_visit_ticks) / N = (delay - 1) / N
 *
 * 验证（N=3600）：
 *   delay=1    → slot=cur+1,  rounds=0   → 1 tick 后触发  ✓
 *   delay=3600 → slot=cur,    rounds=0   → 3600 tick 后触发 ✓
 *   delay=3601 → slot=cur+1,  rounds=1   → 3601 tick 后触发 ✓
 */
tw_id_t
tw_add(struct tw *tw, uint32_t delay_sec, tw_cb_t cb, void *arg)
{
    struct tw_task *task;
    uint32_t        slot;
    uint32_t        rounds;
    tw_id_t         id;

    if (tw == NULL || cb == NULL || delay_sec == 0) {
        log_error("tw_add: invalid argument (tw=%p cb=%p delay=%u)",
                  (void *)tw, (void *)cb, delay_sec);
        return TW_INVALID_ID;
    }

    task = cmn_zalloc(sizeof(*task));
    if (task == NULL) {
        log_error("tw_add: out of memory for task");
        return TW_INVALID_ID;
    }

    slot   = (uint32_t)(((uint64_t)tw->cur + delay_sec) % tw->num_slots);
    rounds = (delay_sec - 1) / tw->num_slots;

    task->rounds = rounds;
    task->cb     = cb;
    task->arg    = arg;

    pthread_mutex_lock(&tw->lock);

    id       = tw->next_id++;
    task->id = id;
    TAILQ_INSERT_TAIL(&tw->slots[slot], task, entry);

    pthread_mutex_unlock(&tw->lock);

    return id;
}

int
tw_cancel(struct tw *tw, tw_id_t id)
{
    struct tw_task *t, *tmp;
    uint32_t        i;
    int             ret = CMN_ERROR;

    if (tw == NULL || id == TW_INVALID_ID)
        return CMN_ERROR;

    pthread_mutex_lock(&tw->lock);

    for (i = 0; i < tw->num_slots; i++) {
        TAILQ_FOREACH_SAFE(t, &tw->slots[i], entry, tmp) {
            if (t->id == id) {
                TAILQ_REMOVE(&tw->slots[i], t, entry);
                cmn_free(t);
                ret = CMN_OK;
                break;
            }
        }
        if (ret == CMN_OK)
            break;
    }

    pthread_mutex_unlock(&tw->lock);

    if (ret != CMN_OK)
        log_warn("tw_cancel: id=%"PRIu64" not found", id);

    return ret;
}

void
tw_tick(struct tw *tw)
{
    TAILQ_HEAD(, tw_task) fire_list;
    struct tw_task       *t, *tmp;
    uint32_t              slot;

    if (tw == NULL)
        return;

    TAILQ_INIT(&fire_list);

    pthread_mutex_lock(&tw->lock);

    tw->cur = (tw->cur + 1) % tw->num_slots;
    slot    = tw->cur;

    TAILQ_FOREACH_SAFE(t, &tw->slots[slot], entry, tmp) {
        if (t->rounds > 0) {
            /* 还未到期，减少剩余圈数 */
            t->rounds--;
        } else {
            /* 到期，移入待触发列表 */
            TAILQ_REMOVE(&tw->slots[slot], t, entry);
            TAILQ_INSERT_TAIL(&fire_list, t, entry);
        }
    }

    pthread_mutex_unlock(&tw->lock);

    /* 在锁外触发回调，避免回调内部调用 tw_add/tw_cancel 导致死锁 */
    TAILQ_FOREACH_SAFE(t, &fire_list, entry, tmp) {
        TAILQ_REMOVE(&fire_list, t, entry);
        t->cb(t->arg);
        cmn_free(t);
    }
}

int
tw_start(struct tw *tw)
{
    if (tw == NULL)
        return CMN_ERROR;

    if (tw->running) {
        log_warn("tw_start: background thread already running");
        return CMN_OK;
    }

    tw->running = true;

    if (pthread_create(&tw->thread, NULL, tw_thread_fn, tw) != 0) {
        log_error("tw_start: pthread_create failed: %s", strerror(errno));
        tw->running = false;
        return CMN_ERROR;
    }

    log_info("tw_start: background thread started");
    return CMN_OK;
}

void
tw_stop(struct tw *tw)
{
    if (tw == NULL || !tw->running)
        return;

    tw->running = false;
    pthread_join(tw->thread, NULL);

    log_info("tw_stop: background thread stopped");
}
