# Molt 项目方案

> **Rust 原创实现的 memcached 兼容缓存服务器** · 2026–2027 开源比赛参赛方案
> 版本 v0.1 · 2026-12-21 · 仓库：<https://github.com/Sakura-501/molt>

---

## 0. 摘要

Molt 是一个用 Rust 原创实现的 memcached 兼容内存缓存服务器。它遵循 memcached
已被成千上万应用依赖的**线协议与数据模型**，并在此基础上构建自己的存储引擎、
并发模型与可观测性，目标是做到：

- **协议兼容**：先文本协议，后二进制协议，行为与 memcached 1.6.x 对齐；
- **内存安全**：整个工作区 `#![forbid(unsafe_code)]`；
- **性能可对标**：用 `memtier_benchmark` 与 memcached 做同机对比，吞吐与尾延迟都有量化验收；
- **可观测、可测试**：兼容的 `stats`、结构化日志、差分测试与模糊测试。

项目名 **Molt**：螃蟹蜕壳才能长大。Molt 以全新的 Rust 实现承载成熟的 memcached
协议，并在自己的壳里持续演进。

---

## 1. 选题背景

### 1.1 memcached 是什么

memcached 是一个高性能的分布式内存键值缓存，2003 年由 Brad Fitzpatrick 为
LiveJournal 开发，现由社区维护，采用 BSD-3-Clause 许可。它把数据库查询结果、API
响应、页面片段、会话数据等放进内存，用极低的延迟承接高频读取，从而显著降低数据库
压力和请求延迟。

它的核心特征：

- 简单的文本/二进制协议：`get`、`set`、`add`、`replace`、`append`、`prepend`、
  `delete`、`incr`、`decr`、`touch`、`stats`、`flush_all` 等；
- 多线程事件驱动网络层 + 每线程哈希表；
- slab 分配器、LRU 淘汰、TTL 过期、CAS；
- 服务端之间不通信，由客户端做一致性哈希分片；
- 默认不持久化，重启即失。

### 1.2 为什么值得做一个新的实现

1. **使用面广**：Web 框架（Django、Rails、Laravel、Spring 等）、自托管服务和大厂
   基础设施里都有 memcached 客户端和部署。
2. **实现成熟但陈旧**：C 代码加上手写内存管理，长期承受缓冲区边界、整数溢出、
   释放后使用等风险；这类问题在缓存这种"处理外部输入"的服务里尤其现实。
3. **性能模型有优化空间**：全局锁、哈希表分片、LRU 锁竞争、slab 内部碎片，都是
   可以量化改进的点。
4. **可观测性有限**：`stats` 之外，现代部署需要 tracing、指标导出、健康检查。
5. **比赛适配性好**：有公开协议文档、官方测试套件、成熟压测工具和客户端库，
   验收标准客观，适合在有限周期内做出可展示的成果。

### 1.3 为什么用 Rust

- **所有权与借用检查**：在编译期消除 UAF、双重释放、缓冲区越界这一类问题；
- **无 GC**：尾延迟可预测，适合缓存服务；
- **零成本抽象**：`Bytes` 零拷贝切片、泛型解析器、trait 分派都可以做到接近 C 的开销；
- **成熟的异步生态**：tokio、tracing、bytes、criterion、proptest、cargo-fuzz；
- **工程可维护性**：模块边界、错误类型、文档测试、clippy 规则都能固化质量。

### 1.4 现有工作与差异化

Rust 生态中已有 memcached 的**客户端库**，也有教学性的小型缓存服务器，但据
Milestone 0 的初步调研，尚无以「memcached 兼容性 + 同机性能对标 + 完整测试矩阵」
为目标的实现。定题前的第一件事就是把这件事查实（见 §6 M0），避免与成熟项目撞车。

差异化定位：

- 兼容性优先：以 memcached 的协议文档和官方测试为唯一行为标准；
- 数据说话：每个阶段都有基准对比和兼容性报告；
- 安全默认：无 `unsafe`、默认只监听回环地址、有资源上限。

### 1.5 原创性说明

Molt 是一个独立设计与实现的原创项目：

- 以 memcached 的公开协议文档作为兼容性规范，全部代码用 Rust 自行设计；
- 存储引擎、并发模型、内存核算、测试与基准体系均为 Molt 自己的设计；
- memcached 是**兼容目标**，不是代码来源；
- 采用 BSD-3-Clause 许可，与 memcached 项目无隶属关系。

---

## 2. 项目目标

### 2.1 总目标

做一个**能与现有 memcached 客户端和部署无缝对接**的 Rust 缓存服务器：客户端无需
修改即可连接，常见工作负载下性能不低于 memcached，并附带完整的测试、基准与文档。

### 2.2 量化验收指标

| 编号 | 指标 | 验收标准 |
| --- | --- | --- |
| G1 | 文本协议兼容 | P0 命令全部实现；memcached 官方文本协议测试用例通过率 100% |
| G2 | 行为兼容 | 过期、CAS、`noreply`、错误字符串、`stats` 关键字段与 memcached 一致 |
| G3 | 客户端兼容 | 至少 4 种主流客户端（Python、Go、Java、Rust）的集成测试通过 |
| G4 | 性能 | 读多写少场景吞吐 ≥ memcached 100%；p99 延迟劣化 ≤ 10%；内存占用 ≤ memcached 115% |
| G5 | 内存安全 | 工作区 `#![forbid(unsafe_code)]`；clippy `-D warnings`；零 panic 路径 |
| G6 | 质量 | 协议与存储层行覆盖率 ≥ 80%；模糊测试 24 小时无崩溃；浸泡测试 24 小时 RSS 稳定 |

指标可根据比赛周期和硬件调整，但"可量化、可复现"的原则不变。

### 2.3 非目标

- **不做分布式一致性/复制**：memcached 本身不做，客户端负责分片；
- **不做持久化**：不实现 extstore / 闪存层（可作为 P2 讨论）；
- **不做代理模式**（memcached proxy）；
- **MVP 不做 SASL/TLS/UDP**：列为 P2，视时间与比赛要求取舍；
- **不追求 100% 内部实现一致**：只保证可观测行为一致，内部数据结构自选。

### 2.4 项目亮点

| 亮点 | 说明 |
| --- | --- |
| 内存安全 | 全工作区 `#![forbid(unsafe_code)]`，从语言层面消除一整类内存错误 |
| 兼容性驱动 | 以官方协议文档为规范，用差分测试逐条对齐行为 |
| 数据说话 | 每个阶段都有吞吐、延迟、内存的对比数据 |
| 原创存储引擎 | 分片并发、分段 LRU、尺寸分级、时间轮过期 |
| 可观测性 | memcached 兼容 `stats` + `tracing` + 可选指标导出 |
| 工程完整 | CI、属性测试、模糊测试、浸泡测试、完整文档 |

---

## 3. 兼容范围与优先级

### 3.1 命令优先级

| 优先级 | 范围 | 说明 |
| --- | --- | --- |
| **P0** | 文本协议：`get` `gets` `set` `add` `replace` `append` `prepend` `delete` `incr` `decr` `touch` `stats` `version` `quit` `flush_all` | MVP 必须全通 |
| **P1** | 二进制协议核心 opcode；`noreply`；绝对过期时间；`stats settings/items/slabs`；`verbosity`；`-p/-m/-c/-t/-I` 兼容参数 | 比赛主交付 |
| **P2** | meta 文本协议（`mg/ms/md/ma/me/mn`）；UDP；SASL；TLS；延迟 `flush_all`；extstore | 视时间取舍 |

### 3.2 必须对齐的语义细节

- `exptime`：`0` 永不过期；`≤ 30 天` 为相对秒数；`> 30 天` 视为绝对 UNIX 时间戳；
- `flags`：32 位无符号，原样存取；
- `CAS`：每次成功写入递增，`gets` 返回，`cas` 命令校验（P1）；
- `noreply`：抑制响应，但错误处理与连接状态不变；
- `incr/decr`：按 u64 解析，`incr` 溢出回绕，`decr` 下限为 0，保留 flags 与 TTL；
- `append/prepend`：忽略 flags/exptime，保留原 TTL；
- 错误字符串：`ERROR`、`CLIENT_ERROR ...`、`SERVER_ERROR ...` 与 memcached 一致；
- 最大 key 250 字节，最大 value 由 `-I` 配置（默认 1 MiB）；
- 连接关闭语义、半包/粘包、流水线请求。

### 3.3 配置兼容

优先支持 memcached 常用命令行参数：`-p`（端口）、`-U`（UDP 端口，P2）、`-l`
（监听地址）、`-m`（内存上限 MiB）、`-c`（最大连接数）、`-t`（线程数）、`-I`
（最大 item 大小）。其余参数按需映射到环境变量或配置文件。

---

## 4. 技术方案

### 4.1 总体架构

```
                         ┌──────────────────────────────┐
   TCP clients  ────────▶│ molt-server                  │
                         │  accept loop (tokio)         │
                         │  per-connection task         │
                         │   ├─ TextParser (incremental)│
                         │   ├─ Command dispatch       │
                         │   └─ Response writer        │
                         └──────────────┬───────────────┘
                                        │ shard by key hash
                         ┌──────────────▼───────────────┐
                         │ molt-core (N shards)         │
                         │  Shard {                     │
                         │    index: HashMap<Key, ItemId>│
                         │    items: Slab<Item>          │
                         │    lru:   segmented LRU       │
                         │    expiry: timer wheel        │
                         │    counters                   │
                         │  }                            │
                         └──────────────────────────────┘
```

### 4.2 crate 划分

| crate | 职责 | 依赖 |
| --- | --- | --- |
| `molt-protocol` | 增量解析文本/二进制协议，命令与错误类型 | `bytes`, `thiserror` |
| `molt-core` | 存储引擎：分片、索引、item、LRU、过期、CAS、统计 | `bytes` |
| `molt-server` | TCP 服务、命令执行、响应渲染、配置、日志 | `molt-*`, `tokio`, `tracing` |
| `molt-bench`（后续） | 自研压测/差分工具 | `molt-*`, `criterion` |

当前仓库已经包含前三者，`molt-bench` 在 M4 加入。

### 4.3 协议层

- **增量解析**：`TextParser::feed(&[u8])` + `next_request() -> Result<Option<Request>>`，
  支持任意分片与流水线；
- **零拷贝**：数据块用 `BytesMut::split_to(...).freeze()` 切出，不在解析层复制；
- **有界缓冲**：命令行上限 8 KiB，value 上限可配置，错误恢复有 64 MiB 丢弃上限；
- **错误恢复**：`key too long`、`value too large` 等情况先吞掉数据块再报错，保持流同步；
- **二进制协议**（P1）：24 字节固定头 + extras + key + value，按 opcode 分派。

### 4.4 存储引擎

**索引**

- 每分片一个 `HashMap<Bytes, ItemId>`（生产版用 `hashbrown` + 快速 hasher）；
- `ItemId` 是 `Slab<Item>` 的稳定索引，删除 O(1)，不移动 item。

**Item 布局与内存核算**

```
Item {
    key: Bytes, value: Bytes, flags: u32, exp: Option<Instant>,
    cas: u64, last_access: Stamp, size_class: u8,
}
```

内存计入：key + value + item 头 + 索引项 + 分配器开销。`used_bytes` 必须与
实际 item 总和严格一致，用属性测试守住这个不变量。

**尺寸分级（替代 slab）**

memcached 使用 slab 分配器来减少碎片；Molt 采用原创的尺寸分级设计：

- 按 2 的幂或几何级数划分 size class；
- 每类一个 `Slab<Box<[u8]>>` 值池 + 空闲链表；
- item 记录 `(class, slot)`，读取时 `&pool[slot]`，全程无需 `unsafe`；
- 写入时分配新块、旧块回收；以少量拷贝换取内存安全与可预测的碎片率。

M2 先用普通的 `Bytes` 分配跑通语义，M4 再引入尺寸分级并用 RSS 对比验证收益。

**淘汰：分段 LRU（SLRU）**

- probation（试用段）+ protected（保护段）；
- 命中后从 probation 提升到 protected，protected 满时降级回 probation；
- 淘汰只从 probation 尾部取，避免扫描型流量污染热点；
- 用索引式侵入链表（`Vec<Node>` + prev/next 下标）实现 O(1)，仍然无 `unsafe`；
- 与 memcached 的 LRU 在同一 trace 上对比命中率。

**过期**

- 惰性：访问时检查 `exp: Option<Instant>`；
- 主动：每分片一个时间轮（timer wheel）或最小堆 + 定期清扫；
- 堆中残留条目用 generation stamp 判失效，避免删除时的复杂同步；
- `flush_all [delay]`：用全局 epoch，递增即逻辑清空，后台惰性回收，避免长时间持锁。

**CAS**

- 每分片一个 `u64` 序号，成功写入时递增并写入 item；
- `gets` 返回，`cas` 命令比较后再写入（P1）。

### 4.5 并发模型

- tokio 多线程 runtime，accept 循环 + 每连接一个 task；
- 存储按 key 哈希分片，分片数默认 `next_power_of_two(CPU 核数)`，可配置；
- 每分片 `Mutex<Shard>`（生产版用 `parking_lot` 或自旋优化）；
- 临界区只做内存操作，不跨 `.await`；
- 多 key `get`：按分片分组，逐个加锁，最后按原始顺序拼响应，绝不同时持有多把锁；
- `stats`：分片计数 + 原子计数聚合；
- 连接数限制用 `Semaphore`，空闲超时用 `tokio::time::timeout`；
- 后续可用 `loom` 对分片逻辑做并发模型检查。

为什么不是 actor-per-core？actor 模型边界清晰，但跨分片请求（multi-get、
`flush_all`）需要额外协调；共享分片 + 短临界区在实现复杂度和性能之间更平衡。
这一点在 `docs/ARCHITECTURE.md` 的 ADR 里记录，后续用基准验证。

### 4.6 网络与 I/O

- `TCP_NODELAY`；读缓冲 8–16 KiB；写响应优先用 `write_vectored`，避免大 value 再拷贝；
- 背压：写操作 `await`，慢客户端不拖垮内存；
- 每连接请求/响应流水线；
- 优雅退出：SIGTERM/SIGINT 后停止 accept，等待存量连接超时关闭。

### 4.7 可观测性

- memcached 兼容 `stats` 字段：`pid` `version` `curr_items` `total_items` `bytes`
  `get_hits` `get_misses` `cmd_get` `cmd_set` `evictions` `expired` `curr_connections`
  `total_connections` 等；
- `tracing` 结构化日志：连接、慢请求、淘汰、错误；
- 可选 Prometheus exporter（feature gate）；
- 健康检查：`version` 或独立 HTTP 端点（P2）。

### 4.8 配置与运维

- 命令行参数兼容 memcached 常用子集；
- `MOLT_ADDR` / `MOLT_MAX_BYTES` 等环境变量（当前 scaffold 已支持）；
- 默认只监听 `127.0.0.1`，显式配置才对外开放；
- 单连接最大 item、最大连接数、空闲超时都有上限。

---

## 5. 关键难点与创新点

1. **兼容性是真正的难点**：协议文档只写了主干，错误字符串、过期边界、`stats`
   字段、`append` 的 flags 语义等细节要靠差分测试逐条对齐。
2. **无 `unsafe` 的内存管理**：用 `Slab` + 索引 + `Bytes` 代替手写指针和
   `malloc/free`，并保持内存核算精确。
3. **分片并发的正确性与性能**：多 key 操作的加锁顺序、`flush_all` 的 epoch
   方案、锁竞争的可观测性。
4. **淘汰策略可量化**：SLRU 与 memcached 的 LRU 在同一 trace 上的命中率、p99 对比。
5. **可测试性**：解析器属性测试（任意字节流不 panic）、存储模型测试
   （参考 `HashMap` 模型对比）、与 memcached 的差分测试。
6. **性能工程**：先用基准定位，再优化；每次优化都保留前后数据。

---

## 6. 里程碑计划（建议 16 周）

> 周期可按比赛实际时间压缩或拉伸；每个里程碑都以"可运行 + 有测试 + 有数据"为完成标准。

| 阶段 | 周次 | 交付物 | 验收标准 |
| --- | --- | --- | --- |
| **M0 调研与基线** | W1 | 协议笔记、Rust 生态同类项目调研、memcached 编译、基线压测脚本 | 能跑通 memcached + memtier；确认无成熟撞车项目 |
| **M1 协议层** | W2–W3 | `molt-protocol` 文本协议完整解析 + 单元/属性测试 | P0 命令全覆盖；任意输入不 panic；分片/流水线测试通过 |
| **M2 存储引擎** | W4–W5 | `molt-core`：TTL、CAS、add/replace、算术、淘汰、统计 | 模型测试通过；内存核算不变量成立 |
| **M3 端到端服务** | W6–W7 | `molt-server`：TCP、命令执行、响应渲染、集成测试 | 主流客户端可读写；P0 命令端到端通过 |
| **M4 并发与分片** | W8–W9 | 分片存储、连接管理、初步基准 | 多核吞吐随核数扩展；无数据竞争（loom/压测） |
| **M5 二进制协议与可观测性** | W10–W11 | 二进制协议、`stats` 扩展、tracing、配置参数 | 二进制客户端兼容；`stats` 字段对齐 |
| **M6 兼容性与模糊测试** | W12–W13 | 差分测试框架、`memcapable`、cargo-fuzz、24h 浸泡 | 兼容性报告；fuzz 无崩溃；RSS 稳定 |
| **M7 性能优化与文档** | W14–W15 | SLRU、尺寸分级、基准报告、架构文档 | G4 指标达成或给出解释；文档完整 |
| **M8 答辩准备** | W16 | 演示脚本、PPT、比赛材料、buffer | 可 5 分钟演示，可 15 分钟讲清设计 |

**每周节奏建议**：周一计划、周三中期检查、周五 demo + 复盘；每两周打一个 tag。

---

## 7. 测试与质量保证

| 层次 | 内容 | 工具 |
| --- | --- | --- |
| 单元测试 | 解析器、存储语义、算术、过期、淘汰 | `cargo test` |
| 属性测试 | 任意字节流不 panic；内存核算不变量；键值模型 | `proptest` |
| 模型测试 | 参考 `HashMap` 模型 vs Store 随机操作序列 | 自研 harness |
| 差分测试 | 同一命令流分别打给 memcached 和 Molt，逐条对比响应 | 自研 Rust/Python 工具 |
| 客户端兼容 | Python `pymemcache`、Go `gomemcache`、Java `spymemcached`、Rust `memcache` | 各语言 CI |
| 官方套件 | libmemcached 的 `memcapable` | `memcapable` |
| 模糊测试 | 文本/二进制解析器、命令流 | `cargo-fuzz`（nightly） |
| 并发测试 | 分片锁顺序、`flush_all` epoch | `loom`（可选） |
| 压测 | 吞吐、p50/p99/p999、RSS | `memtier_benchmark`、`mc-crusher` |
| 浸泡 | 24h 混合负载，观察 RSS/延迟漂移 | 脚本 + 监控 |

CI：格式、clippy `-D warnings`、全量测试、release 构建；Linux 与 macOS 双平台；
夜间任务跑基准与 fuzz 冒烟。

---

## 8. 性能基准方案

### 8.1 环境

- 固定机器与配置，记录 CPU、内存、OS、rustc 版本、memcached 版本；
- 客户端与服务端分开进程（同机时明确说明干扰）；
- 预热 + 多轮取中位数；关闭其他负载。

### 8.2 工具

- `memtier_benchmark`：标准吞吐/延迟；
- `mc-crusher`：memcached 官方压测；
- `hyperfine`：启动/端到端小测；
- `criterion`：库级微基准（解析、哈希、LRU）。

### 8.3 工作负载

| 编号 | 场景 | 典型配置 |
| --- | --- | --- |
| W1 | 小 value 读多写少 | 100 B，95% get / 5% set |
| W2 | 1 KiB 混合 | 90% get / 10% set |
| W3 | 大 value | 100 KiB，80% get / 20% set |
| W4 | multi-get | 每次 10 个 key |
| W5 | 过期密集 | 短 TTL + 高写入 |
| W6 | 热点倾斜 | Zipf 分布 |

### 8.4 指标与验收

- 吞吐（ops/s）、p50/p99/p999 延迟、CPU、RSS；
- 基线：同机 memcached 默认配置；
- 目标：见 §2.2 G4；
- 每次优化前后各跑一轮，记录到 `docs/BENCHMARKS.md`。

---

## 9. 风险与应对

| 风险 | 影响 | 应对 |
| --- | --- | --- |
| 范围过大 | 做不完 | 严格 P0/P1/P2，M6 后冻结功能 |
| 兼容性细节多 | 测试不过 | 差分测试尽早引入（M3 就开始） |
| 性能不达标 | 比赛失分 | 每阶段保留基线；优化有优先级；解释瓶颈 |
| 并发 bug | 数据错乱 | 短临界区、单锁顺序、loom/压测、无 `unsafe` |
| 时间冲突 | 进度延误 | 每两周 tag；buffer 一周；砍 P2 |
| 平台差异 | macOS/Linux 行为不同 | CI 双平台；性能以 Linux 为准 |
| 与已有项目撞车 | 创新性受质疑 | M0 调研查实；强调兼容性与基准差异 |

---

## 10. 交付物

- 完整源码仓库（含 CI、文档、许可证）；
- `docs/PLAN.md`（本文件）、`ARCHITECTURE.md`、`COMPATIBILITY.md`、`TESTING.md`、
  `BENCHMARKS.md`；
- 兼容性报告（命令矩阵 + 差分测试结果）；
- 性能报告（memcached vs Molt，含图表与瓶颈分析）；
- 模糊测试语料与结果；
- 演示脚本与 5/15 分钟讲稿；
- 参赛材料（报名表、安全承诺书、答辩 PPT）；
- 可选的系列技术博客/README 教程。

---

## 11. 团队分工（可选）

| 角色 | 职责 |
| --- | --- |
| 协议/网络 | parser、二进制协议、连接管理 |
| 存储引擎 | 索引、item 生命周期、LRU、过期 |
| 并发/性能 | 分片、锁策略、基准、优化 |
| 测试/质量 | 差分、fuzz、CI、兼容性报告 |
| 文档/答辩 | 文档、演示、PPT、社区 |

单人参赛时按 M1→M8 顺序推进，每个里程碑结束打 tag 并写一页复盘。

---

## 12. 参考资源

- memcached 协议文档：<https://github.com/memcached/memcached/blob/master/doc/protocol.txt>
- memcached 源码与测试：<https://github.com/memcached/memcached>
- memcached wiki：<https://github.com/memcached/memcached/wiki>
- libmemcached / `memcapable`：<https://libmemcached.org/>
- memtier_benchmark：<https://github.com/RedisLabs/memtier_benchmark>
- Rust 异步：<https://tokio.rs/>、<https://rust-lang.github.io/async-book/>
- `mini-redis`（教学参考，Redis 而非 memcached）：<https://github.com/tokio-rs/mini-redis>
- 相关 crate：`bytes`、`tokio`、`hashbrown`、`slab`、`proptest`、`criterion`、
  `cargo-fuzz`、`loom`、`tracing`

---

## 附录 A：仓库结构

```
molt/
├── Cargo.toml                 # workspace
├── crates/
│   ├── molt-protocol/         # 增量协议解析
│   ├── molt-core/             # 存储引擎
│   └── molt-server/           # TCP 服务 + `molt` 二进制
├── docs/                      # 本方案与配套文档
├── .github/workflows/ci.yml
├── LICENSE                    # BSD-3-Clause
└── README.md
```

## 附录 B：当前仓库状态（v0.1 scaffold）

已实现：

- 文本协议 P0 命令，以及 `cas`、`verbosity`、延迟 `flush_all`；
- 二进制协议核心 opcode（get/set/add/replace/delete/incr/decr/append/prepend/
  touch/gat/stat/noop/version/quit 及 quiet 变体）；
- 增量解析、流水线、半包/粘包、`noreply`、错误恢复；
- `ShardedStore` 分片存储：TTL + 过期堆、SLRU 分段淘汰、CAS、算术、
  内存核算、无淘汰模式；
- tokio TCP 服务、memcached 兼容 `stats`（含 `settings`）、CLI 参数、
  连接上限、空闲超时、优雅退出；
- 自带压测工具 `molt-bench`；
- 单元测试、属性测试、集成测试、CI、文档、fuzz 目标脚手架。

待实现（按里程碑）：

- meta 协议、`stats items/slabs`、完整错误字符串对齐；
- 尺寸分级内存池、时间轮；
- 与 memcached 的差分测试、官方套件、基准报告；
- SASL/TLS/UDP（P2）。

## 附录 C：评审维度对照（参考）

> 具体评分标准以比赛通知为准，下表只用于自查。

| 常见评审维度 | Molt 的对应内容 |
| --- | --- |
| 创新性 | 原创存储引擎设计（分片 + SLRU + 尺寸分级）、无 `unsafe` 的并发数据结构 |
| 技术难度 | 协议兼容、并发、内存管理、过期与淘汰、基准优化 |
| 完成度 | 可运行服务 + P0 命令 + 测试 + CI + 文档 |
| 实用性 | 现有 memcached 客户端可直接使用，部署场景真实 |
| 工程质量 | 工作区分层、clippy、属性/差分/模糊测试、基准报告 |
| 开源贡献 | BSD-3-Clause 公开仓库、文档齐全、可持续维护 |
| 展示效果 | `nc`/客户端 demo、压测图表、前后对比 |
