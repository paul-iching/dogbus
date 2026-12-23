#include "mb_worker.h"
#include "cmn_base.h"
#include "cmn_sock.h"
#include <netinet/tcp.h>
#include <sched.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>

#define MB_CONN_HASH_BUCKETS 4096

typedef struct mb_conn {
    uint64_t          conn_id;
    int               fd;
    uint32_t          epoll_events;
    atomic_uint_fast64_t last_active_ms;

    uint8_t          *recv_buf;
    size_t            recv_cap;
    size_t            recv_len;
    mb_frame_parser_t parser;

    mb_tx_queue_t     high_q;
    mb_tx_queue_t     low_q;
    mb_tx_frame_t    *inflight_frame;

    struct mb_conn   *hash_next;
} mb_conn_t;

typedef enum {
    CTRL_ACCEPT_FD = 1,
    CTRL_SEND_TASK = 2,
    CTRL_CLOSE_FD  = 3
} mb_ctrl_type_t;

typedef struct {
    mb_ctrl_type_t type;
    int            fd;
    uint64_t       conn_id;
    bool           high_prio;
    mb_tx_frame_t *frame;
} mb_ctrl_msg_t;

struct mb_worker {
    mb_worker_cfg_t  cfg;
    int              epfd;
    int              wake_efd;
    pthread_t        tid;
    atomic_bool      running;
    mb_mpsc_queue_t  ctrl_q;
    mb_conn_t       *conn_buckets[MB_CONN_HASH_BUCKETS];
};

static __thread mb_worker_t *tls_current_worker = NULL;

static uint64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000ULL + (uint64_t)ts.tv_nsec / 1000000ULL;
}

static void set_nonblocking_nodelay(int fd) {
    sock_set_nonblocking(fd);
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

static mb_conn_t *find_conn(mb_worker_t *w, uint64_t conn_id) {
    mb_conn_t *c = w->conn_buckets[conn_id & (MB_CONN_HASH_BUCKETS - 1)];
    while (c) {
        if (c->conn_id == conn_id) return c;
        c = c->hash_next;
    }
    return NULL;
}

static void tx_queue_push(mb_tx_queue_t *q, mb_tx_frame_t *f) {
    f->next = NULL;
    if (q->tail) q->tail->next = f;
    else q->head = f;
    q->tail = f;
    q->queued_bytes += f->total_len;
}

static mb_tx_frame_t *tx_queue_pop(mb_tx_queue_t *q) {
    mb_tx_frame_t *f = q->head;
    if (!f) return NULL;
    q->head = f->next;
    if (!q->head) q->tail = NULL;
    q->queued_bytes -= f->total_len;
    return f;
}

static void free_tx_queue(mb_tx_queue_t *q) {
    mb_tx_frame_t *f;
    while ((f = tx_queue_pop(q)) != NULL) {
        cmn_free(f->data);
        cmn_free(f);
    }
}

static void destroy_conn(mb_worker_t *w, mb_conn_t *c) {
    uint64_t cid = c->conn_id;
    size_t b = cid & (MB_CONN_HASH_BUCKETS - 1);
    mb_conn_t **pp = &w->conn_buckets[b];
    while (*pp) {
        if (*pp == c) {
            *pp = c->hash_next;
            break;
        }
        pp = &(*pp)->hash_next;
    }
    epoll_ctl(w->epfd, EPOLL_CTL_DEL, c->fd, NULL);
    close(c->fd);
    if (c->inflight_frame) {
        cmn_free(c->inflight_frame->data);
        cmn_free(c->inflight_frame);
    }
    free_tx_queue(&c->high_q);
    free_tx_queue(&c->low_q);
    cmn_free(c->recv_buf);
    cmn_free(c);

    if (w->cfg.on_close) w->cfg.on_close(w, cid, w->cfg.user_ctx);
}

static void update_epoll_write(mb_worker_t *w, mb_conn_t *c, bool want_write) {
    uint32_t target = EPOLLIN | EPOLLRDHUP | (want_write ? EPOLLOUT : 0);
    if (c->epoll_events == target) return;
    struct epoll_event ev = { .events = target, .data.ptr = c };
    if (epoll_ctl(w->epfd, EPOLL_CTL_MOD, c->fd, &ev) == 0) {
        c->epoll_events = target;
    }
}

static int flush_conn_tx(mb_worker_t *w, mb_conn_t *c) {
    for (;;) {
        if (!c->inflight_frame) {
            c->inflight_frame = tx_queue_pop(&c->high_q);
            if (!c->inflight_frame) c->inflight_frame = tx_queue_pop(&c->low_q);
            if (!c->inflight_frame) {
                update_epoll_write(w, c, false);
                return 0;
            }
        }
        mb_tx_frame_t *f = c->inflight_frame;
        while (f->sent_offset < f->total_len) {
            ssize_t n = send(c->fd, f->data + f->sent_offset,
                             f->total_len - f->sent_offset, MSG_NOSIGNAL);
            if (n > 0) {
                f->sent_offset += (size_t)n;
            } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                update_epoll_write(w, c, true);
                return 0;
            } else {
                return -1;
            }
        }
        cmn_free(f->data);
        cmn_free(f);
        c->inflight_frame = NULL;
    }
}

static void enqueue_conn_frame(mb_worker_t *w, mb_conn_t *c,
                               mb_tx_frame_t *frame, bool high_prio) {
    tx_queue_push(high_prio ? &c->high_q : &c->low_q, frame);
    if (flush_conn_tx(w, c) < 0) destroy_conn(w, c);
}

static void process_ctrl_queue(mb_worker_t *w) {
    uint64_t val;
    while (read(w->wake_efd, &val, sizeof(val)) > 0) {}

    void *raw;
    while (mb_mpsc_pop(&w->ctrl_q, &raw)) {
        mb_ctrl_msg_t *msg = (mb_ctrl_msg_t *)raw;
        if (msg->type == CTRL_ACCEPT_FD) {
            set_nonblocking_nodelay(msg->fd);
            mb_conn_t *c = cmn_calloc(1, sizeof(mb_conn_t));
            c->conn_id = msg->conn_id;
            c->fd = msg->fd;
            c->recv_cap = MB_CONN_RECV_BUF_SIZE;
            c->recv_buf = cmn_alloc(c->recv_cap);
            mb_parser_init(&c->parser);
            atomic_init(&c->last_active_ms, now_ms());

            size_t b = c->conn_id & (MB_CONN_HASH_BUCKETS - 1);
            c->hash_next = w->conn_buckets[b];
            w->conn_buckets[b] = c;

            c->epoll_events = EPOLLIN | EPOLLRDHUP;
            struct epoll_event ev = { .events = c->epoll_events, .data.ptr = c };
            epoll_ctl(w->epfd, EPOLL_CTL_ADD, c->fd, &ev);
        } else if (msg->type == CTRL_SEND_TASK) {
            mb_conn_t *c = find_conn(w, msg->conn_id);
            if (c) {
                enqueue_conn_frame(w, c, msg->frame, msg->high_prio);
            } else {
                cmn_free(msg->frame->data);
                cmn_free(msg->frame);
            }
        } else if (msg->type == CTRL_CLOSE_FD) {
            mb_conn_t *c = find_conn(w, msg->conn_id);
            if (c) destroy_conn(w, c);
        }
        cmn_free(msg);
    }
}

static void handle_conn_read(mb_worker_t *w, mb_conn_t *c) {
    for (;;) {
        if (c->recv_len == c->recv_cap) {
            size_t max_cap = MB_MAX_FRAME_BODY + MB_FRAME_HEADER_SIZE;
            if (c->recv_cap >= max_cap) {
                destroy_conn(w, c);
                return;
            }
            size_t new_cap = c->recv_cap * 2;
            if (new_cap > max_cap) new_cap = max_cap;
            uint8_t *nb = cmn_realloc(c->recv_buf, new_cap);
            if (!nb) {
                destroy_conn(w, c);
                return;
            }
            c->recv_buf = nb;
            c->recv_cap = new_cap;
        }

        ssize_t n = recv(c->fd, c->recv_buf + c->recv_len, c->recv_cap - c->recv_len, 0);
        if (n > 0) {
            c->recv_len += (size_t)n;
            atomic_store_explicit(&c->last_active_ms, now_ms(), memory_order_relaxed);

            size_t offset = 0;
            while (offset < c->recv_len) {
                size_t consumed = 0;
                mb_frame_header_t hdr;
                const uint8_t *body = NULL;
                int rc = mb_parser_feed(&c->parser, c->recv_buf + offset,
                                        c->recv_len - offset, &consumed, &hdr, &body);
                if (rc == 1) {
                    if (w->cfg.on_frame) {
                        w->cfg.on_frame(w, c->conn_id, &hdr, body, w->cfg.user_ctx);
                    }
                    offset += consumed;
                } else if (rc == 0) {
                    break;
                } else {
                    destroy_conn(w, c);
                    return;
                }
            }
            if (offset > 0) {
                if (offset < c->recv_len) {
                    cmn_memmove(c->recv_buf, c->recv_buf + offset, c->recv_len - offset);
                }
                c->recv_len -= offset;
            }
        } else if (n == 0) {
            destroy_conn(w, c);
            return;
        } else {
            if (errno == EAGAIN || errno == EWOULDBLOCK) return;
            destroy_conn(w, c);
            return;
        }
    }
}

static void *worker_main(void *arg) {
    mb_worker_t *w = (mb_worker_t *)arg;
    tls_current_worker = w;

    if (w->cfg.cpu_core >= 0) {
        cpu_set_t cpuset;
        CPU_ZERO(&cpuset);
        CPU_SET(w->cfg.cpu_core, &cpuset);
        pthread_setaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
    }

    struct epoll_event events[MB_WORKER_MAX_EVENTS];
    while (atomic_load_explicit(&w->running, memory_order_acquire)) {
        int nfds = epoll_wait(w->epfd, events, MB_WORKER_MAX_EVENTS, 50);
        for (int i = 0; i < nfds; i++) {
            if (events[i].data.ptr == NULL) {
                process_ctrl_queue(w);
                continue;
            }
            mb_conn_t *c = (mb_conn_t *)events[i].data.ptr;
            uint32_t ev = events[i].events;
            if (ev & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) {
                destroy_conn(w, c);
                continue;
            }
            if (ev & EPOLLIN) handle_conn_read(w, c);
            if ((ev & EPOLLOUT) && find_conn(w, c->conn_id) == c) {
                if (flush_conn_tx(w, c) < 0) destroy_conn(w, c);
            }
        }
    }
    return NULL;
}

mb_worker_t *mb_worker_create(const mb_worker_cfg_t *cfg) {
    mb_worker_t *w = cmn_calloc(1, sizeof(mb_worker_t));
    if (!w) return NULL;
    w->cfg = *cfg;
    w->epfd = epoll_create1(EPOLL_CLOEXEC);
    w->wake_efd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    mb_mpsc_init(&w->ctrl_q, 16384);

    struct epoll_event ev = { .events = EPOLLIN, .data.ptr = NULL };
    epoll_ctl(w->epfd, EPOLL_CTL_ADD, w->wake_efd, &ev);
    return w;
}

void mb_worker_destroy(mb_worker_t *w) {
    if (!w) return;
    for (size_t i = 0; i < MB_CONN_HASH_BUCKETS; i++) {
        while (w->conn_buckets[i]) destroy_conn(w, w->conn_buckets[i]);
    }
    mb_mpsc_destroy(&w->ctrl_q);
    close(w->wake_efd);
    close(w->epfd);
    cmn_free(w);
}

int mb_worker_start(mb_worker_t *w) {
    atomic_store_explicit(&w->running, true, memory_order_release);
    return pthread_create(&w->tid, NULL, worker_main, w);
}

void mb_worker_stop(mb_worker_t *w) {
    atomic_store_explicit(&w->running, false, memory_order_release);
    uint64_t one = 1;
    ssize_t unused = write(w->wake_efd, &one, sizeof(one));
    (void)unused;
    pthread_join(w->tid, NULL);
}

static void push_ctrl(mb_worker_t *w, mb_ctrl_msg_t *msg) {
    while (!mb_mpsc_push(&w->ctrl_q, msg)) mb_cpu_relax();
    uint64_t one = 1;
    ssize_t unused = write(w->wake_efd, &one, sizeof(one));
    (void)unused;
}

int mb_worker_accept_fd(mb_worker_t *w, int client_fd, uint64_t conn_id) {
    mb_ctrl_msg_t *msg = cmn_calloc(1, sizeof(mb_ctrl_msg_t));
    msg->type = CTRL_ACCEPT_FD;
    msg->fd = client_fd;
    msg->conn_id = conn_id;
    push_ctrl(w, msg);
    return 0;
}

int mb_worker_send_frame(mb_worker_t *w, uint64_t conn_id,
                         const mb_frame_header_t *hdr,
                         const void *body, bool high_prio) {
    size_t total = MB_FRAME_HEADER_SIZE + (size_t)hdr->body_len;
    mb_tx_frame_t *f = cmn_calloc(1, sizeof(mb_tx_frame_t));
    f->data = cmn_alloc(total);
    f->total_len = total;
    mb_encode_header(f->data, hdr);
    if (hdr->body_len > 0 && body) {
        cmn_memcpy(f->data + MB_FRAME_HEADER_SIZE, body, (size_t)hdr->body_len);
    }

    if (tls_current_worker == w) {
        mb_conn_t *c = find_conn(w, conn_id);
        if (c) {
            enqueue_conn_frame(w, c, f, high_prio);
        } else {
            cmn_free(f->data);
            cmn_free(f);
            return -1;
        }
        return 0;
    }

    mb_ctrl_msg_t *msg = cmn_calloc(1, sizeof(mb_ctrl_msg_t));
    msg->type = CTRL_SEND_TASK;
    msg->conn_id = conn_id;
    msg->high_prio = high_prio;
    msg->frame = f;
    push_ctrl(w, msg);
    return 0;
}

void mb_worker_close_conn(mb_worker_t *w, uint64_t conn_id) {
    mb_ctrl_msg_t *msg = cmn_calloc(1, sizeof(mb_ctrl_msg_t));
    msg->type = CTRL_CLOSE_FD;
    msg->conn_id = conn_id;
    push_ctrl(w, msg);
}
