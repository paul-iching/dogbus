# 高性能混合存储消息总线系统设计与需求规格总纲

**文档版本：** v1.2（完整设计基线）  
**目标平台：** Linux（x86_64 / ARM64），原生 C 语言（C11 标准）实现  
**技术基因：** 融合 NATS JetStream（层级路由与流语义）、Redis（紧凑内存结构与滑动窗口治理）、WiredTiger（内存/磁盘双态分离与高性能持久化）。

---

## 一、 技术基因提炼与系统概述

| 借鉴来源 | 核心技术精华 | 在本消息总线中的转化应用 |
| :--- | :--- | :--- |
| **NATS Server** | 层级主题路由（Sublist Trie + LRU 缓存）、极简协议解析、Push/Pull 双模消费语义。 | **路由与消费层：** 采用 Subject 前缀树路由 + 热点缓存，原生支持单播、多消费者组播扇出，以及 Push 实时订阅与 Pull 区间补洞协同。 |
| **Redis** | 连续紧凑内存编码（`listpack` / `EMBSTR`）、分段哈希表、滑动窗口淘汰与分级内存管理。 | **内存热数据层：** 避免海量小消息产生碎片与指针膨胀，将批次消息打包为定长紧凑内存帧（Batch Frame）驻留内存，支撑微秒级组播转发与原地覆盖。 |
| **WiredTiger** | 内存/磁盘双态分离（SkipList + 不可变块存储）、Hazard Pointer 无锁安全回收、WAL 槽位并发合并刷盘、Reconciliation 异步归并。 | **存储与并发层：** 写线程通过无锁跳表与聚合 WAL 落盘；后台线程异步将超过 5 分钟保护期的内存帧调和压缩为不可变磁盘段（`.seg`），实现冷热数据无缝分级。 |

---

## 二、 系统需求规格说明书（PRD v1.2）

### 2.1 核心概念与数据模型规范
1. **消息流（Stream）与序号（Sequence）：**
   * 每个消息流拥有全局唯一名称，独立管理存储空间与序号空间。
   * 序号采用无符号 64 位整数（`uint64_t`），在单个 Stream 内从 `1` 开始单调递增（`0` 保留作为控制帧或未初始化标识）。
   * **流状态边界三元组：**
     * `begin`（`min_seq`）：当前流中尚未被容量/过期策略淘汰的最早有效消息序号（空流时为 `0`）。
     * `current`：消费视角下的当前已投递/处理序号。
     * `max`（`max_seq`）：当前流已成功写入并提交的最新最大序号（空流时为 `0`）。
2. **单条消息元数据契约：**
   * **`msg_uuid`（128-bit UUID）：** 消息级别的全局唯一业务标识，强制非空且不可为全零。
   * **`msg_tm_create`（uint64_t）：** 消息创建时的 Unix 秒级时间戳。
   * **`expected_seq`（uint64_t，严格模式必填）：** 生产者期望写入的流序号。
   * **`payload`（二进制字节流）：** 业务消息体及长度标识。

### 2.2 FR-01：生产者写入有效性校验与原地覆盖机制
服务端接收到生产者写入请求时，严格按以下 **4 级漏斗顺序**执行原子校验：
1. **UUID 非空合法性校验（优先级 1）：** 检查 `msg_uuid` 是否存在且非全零，不通过立即拒绝返回 `ERR_INVALID_UUID`。
2. **创建时间新鲜度校验（优先级 2）：** 校验 `msg_tm_create >= (server_now_sec - 300)` 且 `<= server_now_sec + 60`，落后超过 5 分钟返回 `ERR_MSG_EXPIRED`（附带 `server_now_sec`）。
3. **1 小时内存去重与“保留原 `seq` 原地覆盖”（优先级 3）：** 维护最近 1 小时（3600s）`msg_uuid -> orig_seq` 映射。命中后保持 `orig_seq` 不变原地覆盖热区数据、追加覆盖型 WAL 并刷新 1 小时 TTL；若已有活跃消费者越过 `orig_seq`，下推高优先级 `OP_MSG_UPDATED(orig_seq)` 通知重拉。
4. **新消息写入与双模式序号校验（优先级 4）：** 松散模式直接分配 `max_seq + 1`；严格模式强校验 `expected_seq == max_seq + 1`，跳号返回 `ERR_SEQ_GAP(req_seq, max_seq)`，落后返回 `ERR_SEQ_STALE`。

### 2.3 FR-02 ~ FR-06 核心规范摘要
* **Push + Pull 双模状态机：** `CATCH_UP`（历史追赶）$ightarrow$ `LIVE_PUSH`（实时推送稳态）$ightarrow$ `GAP_HEALING`（断层补洞态）。
* **Stream Stats 订阅：** 推送 `(begin, current, max)` 三元组，支持消费者尾部静默丢包兜底检测。
* **区间限流拉取：** `[begin, end]` 闭区间冷热联合检索，单次上限 `2MB / 5000 条` 截断置位 `FLAG_HAS_MORE`，单连接并发互斥（`ERR_PULL_IN_FLIGHT`）及令牌桶限流（`ERR_RATE_LIMITED`）。
* **帧级多路复用优先级调度：** 单帧原子连续发送，高优先级队列（心跳、实时 Push、覆盖通知、Stats）抢占低优先级队列（Pull 补洞分片）。
* **`Server Manager` 总控线程（100ms Tick）：** 负责 WAL Group-Commit 刷盘调度、5 分钟保护期后热转冷 Reconcile、1 小时 UUID 去重清理、15s 心跳超时 Session 清理、无锁 Metric 聚合及黄（75%）/红（85%）双级资源背压保护。

---

## 三、 长连接二进制通信协议（24 字节 Big-Endian 帧头）

| 字节偏移 | 字段名称 | 类型长度 | 取值与语义规范 |
| :--- | :--- | :--- | :--- |
| `0 ~ 1` | `magic` | `uint16_t` | `0x4D42` (`"MB"`) |
| `2` | `version` | `uint8_t` | `0x01` |
| `3` | `opcode` | `uint8_t` | `0x01` PING, `0x02` PONG, `0x03` FLOW_CTRL, `0x04/0x05` CREATE_STREAM, `0x10/0x11` PUB, `0x20/0x21` SUB, `0x22` PUSH_MSG, `0x23` MSG_UPDATED, `0x24` STATS_NOTIFY, `0x30/0x31` QUERY_MAX, `0x32/0x33` PULL, `0x40/0x41` ADMIN_METRICS |
| `4 ~ 5` | `flags` | `uint16_t` | `FLAG_STRICT(0x01)`, `FLAG_OVERWRITE(0x02)`, `FLAG_HAS_MORE(0x04)`, `FLAG_COMPRESSED(0x08)`, `FLAG_HIGH_PRIO(0x10)` |
| `6 ~ 7` | `status` | `uint16_t` | `STATUS_OK(0x0000)`, `ERR_INVALID_UUID(0x0101)`, `ERR_MSG_EXPIRED(0x0102)`, `ERR_SEQ_GAP(0x0103)`, `ERR_SEQ_STALE(0x0104)`, `ERR_STREAM_NOT_FOUND(0x0105)`, `ERR_STREAM_EXISTS(0x0106)`, `ERR_SEQ_OUT_OF_RANGE(0x0201)`, `ERR_PULL_IN_FLIGHT(0x0202)`, `ERR_RATE_LIMITED(0x0203)`, `ERR_INTERNAL_IO(0x0500)` |
| `8 ~ 15` | `req_id` | `uint64_t` | 请求关联 ID |
| `16 ~ 23` | `body_len` | `uint64_t` | 载荷字节长度 |

---

## 四、 四阶段研发里程碑与验收标准
* **Sprint 0：** 工程脚手架、CMake Sanitizer 构建、MPSC 无锁队列、Hazard Pointer、CRC32。
* **Sprint 1 (M1)：** 24B 二进制协议流式拆包器、64KB 内存紧凑帧、10 层跳表、多核 `epoll` Worker 与双级发送队列。
* **Sprint 2 (M2)：** 4 级写入漏斗、5 分钟新鲜度窗、1 小时 64 分片 UUID 去重与变长原地覆盖、严格 Gap 反馈与消费者双模补洞 SDK。
* **Sprint 3 (M3)：** WAL Group-Commit 持久化、5 分钟热区锁定后 Reconcile 冷段归并（`.seg/.idx`）、令牌桶限流与 `Server Manager` 总控线程。
* **Sprint 4 (M4)：** 崩溃恢复与断电半写帧（Torn Write）CRC32 截断、1 小时去重表重建、动态多流路由器、`mb_cli`、`mb_bench`、`mb_exporter` 及混沌测试套件。
