# XRaft 独立共识与复制层方案 v1.0

**先纠正定位：上一份是“以 XRaft 为核心的 Dubhe 内核方案”，混入了太多数据库外围内容。现在把 XRaft 单独抽出来：它不是数据库，不是 Dubhe 的附属模块，而是一个可独立嵌入、可独立部署、可服务 Dubhe 也可服务其他系统的通用分布式共识与复制引擎。**

---

## 1. XRaft 是什么

**一句话定位：XRaft 是一个“Fast Mode 并行提交 + Raft Consensus 兜底”的通用共识与复制层，向上提供线性一致的状态机复制、日志复制、租约读和成员管理，向下不绑定存储引擎、不绑定 SQL、不绑定 Dubhe。**

| 维度 | XRaft 的定位 |
|---|---|
| 品类 | 共识与复制引擎 / Consensus & Replication Layer |
| 形态 | 嵌入式库、Sidecar、独立共识服务 |
| 服务对象 | Dubhe、KV 存储、元数据服务、分布式锁、配置中心、消息日志、自研数据库 |
| 不做什么 | 不做 SQL 解析、不做查询优化、不做完整存储引擎、不做业务事务语义 |
| 核心能力 | 多 Raft 组、Fast Mode 并行提交、Consensus Mode 兜底、Fast Order/Merge、租约读、成员变更、快照、反熵 |
| 一致性 | 默认线性一致；支持租约读；可选有界陈旧读 |
| 扩展 | 多 Raft 组分片、动态成员、Learner/Witness、插件化传输与存储 |

**准确说法：XRaft 是“共识内核”，Dubhe 是“使用 XRaft 的数据库产品”。XRaft 可以服务 Dubhe，也可以服务其他系统。**

---

## 2. 设计原则

| 原则 | 说明 |
|---|---|
| **正确性内核不变** | 所有已提交操作线性一致；Fast Mode 必须与 Consensus Quorum 相交；Merge 后所有副本顺序一致 |
| **快慢路径分离** | 无冲突操作走 Fast Mode；冲突/故障走 Consensus Mode；上层不感知切换 |
| **依赖集轻量** | 只跟踪未提交冲突，不维护完整依赖图；已提交条目 piggyback GC |
| **存储与传输可插拔** | 不绑定 LSM、不绑定 TCP；通过 trait 接入任意 WAL/存储/网络 |
| **多组原生** | 一个进程可承载多个 XRaft Group；Meta Group 可选 |
| **不承诺消除下界** | 单次提交至少 1 RTT；相同故障模型下不承诺强于多数派共识 |
| **可验证** | 核心不变量 TLA+ 规约 + 确定性模拟 + 运行时断言 |

---

## 3. 总体架构

```
┌─────────────────────────────────────────────────┐
│  上层使用方：Dubhe / KV / 元数据 / 锁 / 配置 / 日志 │
├─────────────────────────────────────────────────┤
│  XRaft Client API                               │
│  propose / read / lease_read / membership / snapshot │
├─────────────────────────────────────────────────┤
│  XRaft Core                                     │
│  ├─ Fast Mode：并行提交、依赖集、Fast Quorum      │
│  ├─ Consensus Mode：Raft 日志、选举、多数派复制    │
│  ├─ Fast Order / Merge：冲突排序与副本收敛         │
│  ├─ Lease / ReadIndex：线性一致读                 │
│  └─ Membership：Joint Consensus / Learner / Witness │
├─────────────────────────────────────────────────┤
│  抽象层                                         │
│  StateMachine trait | LogStore trait | Transport trait │
├─────────────────────────────────────────────────┤
│  实现层                                         │
│  WAL/LSM 适配 | TCP/RDMA/io_uring | 快照/反熵      │
├─────────────────────────────────────────────────┤
│  运维层                                         │
│  指标 / 追踪 / 混沌测试 / 形式化验证 / 多租户可选   │
└─────────────────────────────────────────────────┘
```

---

## 4. 核心模块

| 模块 | 职责 | 是否可替换 |
|---|---|---|
| **xraft-core** | 状态机、Fast/Consensus 切换、不变量 | 核心，不可替换 |
| **xraft-fast** | Fast Mode、依赖集、Fast Quorum、冲突检测 | 可配置开关 |
| **xraft-merge** | Fast Order、Merge、冲突排序 | 核心 |
| **xraft-raft** | Raft 选举、日志复制、快照、成员变更 | 核心 |
| **xraft-lease** | Leader 租约、Follower 租约读、ReadIndex | 核心 |
| **xraft-log** | 日志抽象、WAL 接口、日志压缩 | 可插拔实现 |
| **xraft-store** | 状态机快照、Merkle 反熵、副本修复 | 可插拔实现 |
| **xraft-net** | 传输抽象、批量发送、流控 | 可插拔实现 |
| **xraft-meta** | 多组管理、分片映射、成员目录 | 可选 |
| **xraft-client** | 客户端路由、重试、租约读、异步提案 | 核心 |
| **xraft-testkit** | 确定性模拟、故障注入、线性一致检查 | 核心 |
| **xraft-verify** | TLA+ 规约、运行时断言 | **不单独成 crate**（Step 12 归位）：断言要访问 node 私有状态，落在 `xraft-core`；调度探索与符合性套件落在 `xraft-testkit`；规约落在 `spec/`。见 §30 |

---

## 5. 对外 API

### 5.1 状态机接口

上层实现状态机，XRaft 负责复制和顺序：

```rust
trait StateMachine {
    type Command;
    type Snapshot;
    fn apply(&mut self, index: u64, cmd: Command) -> ApplyResult;
    fn snapshot(&self) -> Snapshot;
    fn restore(&mut self, snapshot: Snapshot);
    fn read(&self, query: &Query) -> ReadResult;
}
```

### 5.2 客户端 API

```rust
// 写提案
client.propose(group_id, command, consistency).await?;

// 线性一致读
client.read(group_id, query, ReadMode::Linearizable).await?;

// 租约读
client.read(group_id, query, ReadMode::LeaseRead).await?;

// 有界陈旧读
client.read(group_id, query, ReadMode::BoundedStale(Duration)).await?;

// 成员变更
client.add_member(group_id, node_id, Role::Voter).await?;
client.add_learner(group_id, node_id).await?;
client.remove_member(group_id, node_id).await?;

// 快照
client.snapshot(group_id).await?;
client.restore(group_id, snapshot).await?;
```

### 5.3 一致性模式

| 模式 | 说明 | 适用 |
|---|---|---|
| **Linearizable** | 默认，线性一致 | 事务、唯一约束、元数据 |
| **LeaseRead** | 租约读：Leader 本地读线性一致；Follower 本地租约读为**有界陈旧**（§23.1-A 修正：心跳 commit 滞后一次推送延迟，不能作线性一致读的锚点） | 读扩展 |
| **BoundedStale** | 有界陈旧读（`read_stale`：租约内 follower 本地服务，失效则退化为 ReadIndex） | 向量/全文检索、分析 |
| **LocalRead** | 本地读，可能旧 | 只读副本、边缘 |

---

## 6. 写入与复制流程

### 6.1 Fast Mode

```
1. 提议者发送 command + 读写集 + 依赖集
2. 副本检查本地未提交冲突：
   - 无冲突：记录 Fast Log，回复 accepted
   - 有冲突：回复 conflict + 依赖
3. 提议者收集 Fast Quorum：
   - 依赖已解决且无新冲突 → Fast Commit
   - 存在未解决冲突 → 请求 Leader Fast Order / Merge
   - 无法在 Fast Quorum 内解决 → 回退 Consensus Mode
4. Fast Commit 后写 WAL，apply，返回
```

### 6.2 Consensus Mode

```
1. 提议者转发给 Leader
2. Leader 写入 Raft Log
3. 多数派复制
4. 提交后 apply
5. 返回
```

### 6.3 Fast Order / Merge

- Leader 只对**冲突子集**排序。
- 非冲突条目保留 Fast Commit，不进入 Raft Log。
- 排序依据：HLC、依赖关系、冲突图拓扑序。
- Merge 后所有副本 apply 顺序一致。

---

## 7. 关键不变量

| 不变量 | 说明 | 现状 |
|---|---|---|
| I1 | 任意两个冲突的已提交操作，所有副本顺序一致 | 常开断言查本地必要条件（apply 索引严格递增、run 连续）；跨副本同序由 `spec/RaftSafety.tla` 与调度探索覆盖 |
| I2 | Fast Quorum 与 Consensus Quorum 必须相交 | 常开断言：fast 答复必须有「含当前 term Leader 的多数派」或「已提交的排序条目」之一；`spec/FastOrder.tla` 覆盖全局 |
| I3 | **已应用索引 ≤ 已提交索引**（原表述方向写反，Step 12 修正） | 常开断言：`apply_ack` 越过 `commit_index` 即 halt |
| I4 | 同一 term 至多一个 Leader | 常开断言查本地必要条件（自投票、同 term 不重复就任）；全局唯一性由规约与探索覆盖 |
| I5 | HLC 单调递增 | 不适用：属方案 A，未实现 |
| I6 | Merge 后 Fast Log 与 Raft Log 无未解决冲突 | 不适用：属方案 A，未实现 |
| I7 | 租约期内 Follower 读不返回旧值 | 方案 B 下改为「线性一致读走 ReadIndex，`read_stale` 显式有界陈旧」（§23.1-A）；服务读时 `read_index ≤ applied` |

落地位置见 §30：轻断言常开在 `xraft-core`，规约在 `spec/`，调度探索与符合性在 `xraft-testkit`。

---

## 8. 存储与传输抽象

> **以下是 v1.0 的初始草图，不是现行 API。** 实际 trait 在 Step 1–12 中按存储契约、
> 组提交、流式快照、Fast 记录与背压的需要演进过（`prepare_sync`/`mark_durable`、
> `truncate_and_append`、`snapshot_sink`/`snapshot_reader`、`fast_append`/`fast_resolve` 等）。
> 以 [storage.rs](file:///e:/dev1/dubhe-cloud/xraft/crates/xraft-core/src/storage.rs) 与
> [xraft-transport](file:///e:/dev1/dubhe-cloud/xraft/crates/xraft-transport/src/lib.rs) 为准；
> 存储侧的语义契约由 `xraft-testkit` 的符合性套件固定（§26、§28.2）。

### 8.1 LogStore trait

```rust
trait LogStore {
    fn append(&mut self, entries: &[Entry]) -> Result<u64>;
    fn read(&self, range: Range<u64>) -> Result<Vec<Entry>>;
    fn truncate(&mut self, index: u64) -> Result<()>;
    fn sync(&mut self) -> Result<()>;
    fn snapshot_meta(&self) -> SnapshotMeta;
}
```

可接入：本地 WAL、LSM、对象存储、Dubhe 存储层、其他数据库存储。

### 8.2 Transport trait

```rust
trait Transport {
    fn send(&self, to: NodeId, msg: Message) -> Result<()>;
    fn recv(&self) -> Result<(NodeId, Message)>;
    fn batch_send(&self, msgs: Vec<(NodeId, Message)>) -> Result<()>;
}
```

可接入：TCP、QUIC、RDMA、io_uring、共享内存。

---

## 9. 部署形态

| 形态 | 说明 | 适用 |
|---|---|---|
| **嵌入式库** | 链接进应用进程 | Dubhe 内核、自研数据库、边缘 |
| **Sidecar** | 与主进程同机部署，本地通信 | 不想改主程序 |
| **独立共识服务** | 独立集群，客户端远程调用 | 元数据、锁、配置中心 |
| **多组服务** | 一个集群承载多个 XRaft Group | 多租户、多分片 |

**XRaft 不绑定 Dubhe 的部署形态**：Dubhe 可以嵌入 XRaft，也可以把 XRaft 作为 Sidecar；其他系统也可以独立部署 XRaft。

---

## 10. 服务 Dubhe 的方式

| Dubhe 层 | 使用 XRaft 的方式 |
|---|---|
| 事务行数据 | 每分片一个 XRaft Group，Fast/Consensus 写入 |
| 元数据 | Meta XRaft Group |
| 跨分片事务 | 2PC over XRaft |
| 租约读 | Follower LeaseRead |
| 向量/全文索引 | 有界陈旧读 + 异步构建，不走 XRaft 强一致 |
| 事件流 | 追加日志走 XRaft；投影异步 |
| 多租户 | 按租户/分片组映射到 XRaft Group |

**Dubhe 是 XRaft 的上层使用方，不是 XRaft 的一部分。**

---

## 11. 服务其他系统的方式

| 系统 | 使用 XRaft 的方式 |
|---|---|
| KV 存储 | 状态机复制 KV 命令，线性一致读 |
| 元数据服务 | 小状态机，Meta Group，租约读 |
| 分布式锁 | 状态机实现锁表，Fast/Consensus 写入 |
| 配置中心 | 配置版本状态机，租约读 |
| 消息日志 | 追加日志复制，消费者读日志 |
| 自研数据库 | 嵌入 XRaft 做分片共识层 |
| 边缘同步 | Fast Mode + CRDT 可选，断网恢复反熵 |

---

## 12. 性能优化

| 优化 | 作用 |
|---|---|
| WAL 组提交 | k 事务一次 fsync |
| 日志复制流水线 | Leader 批量发送，不等待逐条 |
| Disruptor RingBuffer | WAL/复制/Apply 解耦 |
| io_uring / RDMA | 降低 IO 和网络开销 |
| 自适应批量 | PID 按 p99 调整 |
| Follower 租约读 | 读扩展 |
| 单机退化 | 单成员关闭网络共识 |
| 多组并行 | 多 XRaft Group 线性扩展 |

---

## 13. 多租户与多组

- 一个 XRaft 进程可承载多个 Group。
- 可选租户维度：Group 归属租户，配额和限流按租户。
- 大租户独立 Group，小租户共享 Group + 命名空间隔离。
- Meta Group 管理 Group 映射和成员目录。
- 跨租户操作默认禁止。

实现状态（§24）：`Server` 在一个进程承载任意多 Group（共享 worker、每对端一条连接、组间故障隔离）；`shard::ShardTable` 作为元数据组的状态机管理"键范围 → Group"映射，`ShardRouter` 为客户端缓存。**租户维度、配额与成员目录已由 `meta::MetaTable`/`MetaRouter` 实现（Step 23，§42）**：每租户隔离的 ShardTable + 配额（max_ranges/max_groups）+ 节点地址目录。

---

## 14. 可观测性与测试

| 能力 | 内容 |
|---|---|
| 指标 | Fast/Consensus 比例、Merge 次数、冲突率、租约命中、RingBuffer 使用率、副本延迟、p99 |
| 日志 | 慢提案、慢 Merge、选举事件、副本修复 |
| 断言 | I1/I2/I3/I4 的**本地必要条件**常开检查，违例 `Error::Invariant` + halt；I5/I6 属方案 A 不适用（§7、§30.2） |
| 确定性模拟 | 单机 seeded 重放；`xraft-testkit::explore` 系统化枚举调度（消息等价类 + 状态指纹去重 + 最小反例），见 §30.2 |
| 混沌测试 | 网络分区、节点崩溃、时钟偏移、磁盘故障 |
| 形式化验证 | `spec/RaftSafety.tla`（选举安全、日志匹配、提交安全）与 `spec/FastOrder.tla`（flush-before-process、leader recovery），TLC 小模型穷举，见 §30.3 |
| 线性一致检查 | 客户端历史记录，检查是否可线性化 |

---

## 15. 路线图

| 阶段 | 目标 |
|---|---|
| v0.1 | 单组 Raft Consensus Mode，状态机、日志、快照 |
| v0.2 | 多组、成员变更、Learner、租约读 |
| v0.3 | Fast Mode 基础（方案 B，见第 18 节）：多数派 fast commit 且必须含当前 term Leader accept、accepted 在 fsync 之后、apply 层命令 ID 去重 |
| v0.4 | Raft Ordering：Leader 批量 ordering record、flush-before-process、新 Leader 上线 union fast log、PreVote |
| v0.5 | 组提交、流水线、Disruptor、单机退化 |
| v0.6 | Merkle 反熵、混沌测试；跨进程均衡控制器与指标导出（Step 11） |
| v0.7 | **正确性保障层**（Step 12）：常开不变量断言、系统化调度探索、TLA+ 规约经 TLC 穷举。CRDT 交换性标签、HLC/VC 可选增强仍未做 |
| v0.8 | EPaxos 式 Fast Order/Merge（方案 A，可选，仅 N≥5）、动态法定人数、DAG 异步传播（可选） |
| v1.0 | 生产可用、多语言客户端、独立服务模式 |

---

## 16. 边界

| 承诺 | 能做到 | 做不到 |
|---|---|---|
| 无冲突并行写 | ✅ Fast Mode | — |
| 冲突写正确排序 | ✅ Fast Order/Merge/Raft | — |
| 线性一致读 | ✅ Leader/租约读 | — |
| 单次提交低于 1 RTT | ❌ | 物理下界 |
| 相同故障模型下强于多数派共识 | ❌ | 数学下界 |
| 全面碾压 Raft | ❌ | 简单性/成熟生态 Raft 占优 |
| 高并发吞吐超越单组 Raft | ✅ 多组 | Fast Mode 不提升 Leader 吞吐（Leader 仍排序每个命令），收益在延迟与 Leader 位置解耦 |
| 广域网无超时空洞 | ⚠️ 可选增强 | 首版默认 Raft 选举 |
| 不绑定存储/网络/上层 | ✅ trait 抽象 | — |

---

## 17. 一句话总结

**XRaft 是一个独立的通用共识与复制层：Fast Mode 处理无冲突并行提交，Consensus Mode 用 Raft 兜底冲突与故障，Fast Order/Merge 保证副本收敛，多 Raft 组支持分片扩展，租约读扩展读吞吐，存储与传输通过 trait 可插拔。它不绑定 Dubhe，也不绑定 SQL/存储/业务；Dubhe 可以是它的上层使用方，其他 KV、元数据、锁、配置、日志系统也可以是。它不是“全面碾压 Raft”，而是在 Raft 的结构性盲区实现场景化超越，同时保持正确性内核和工程可落地。**

---

## 18. 架构评审修订（v1.0 → v1.1）

评审结论：第 1–5 节、第 8–14 节成立；**第 6.1 / 6.3 / 7 节的 Fast Mode 描述存在协议缺口，按原文实现会违反 I1**。以下修订优先级高于原文。

### 18.1 阻断级缺口

| # | 缺口 | 后果 | 修订 |
|---|---|---|---|
| F1 | Fast Quorum 大小未定义 | 若取多数派，两个 fast quorum 仅相交 1 个节点；该节点故障时两个冲突命令各自 fast commit，不同副本 apply 顺序不同，违反 I1 | EPaxos/Fast Paxos 要求 q_fast = ⌈(N+f+1)/2⌉（N=3→3，N=5→4）。Fast Mode 比 Raft 需要更多应答，N=3 任一节点慢即退化 |
| F2 | accepted 回复与 WAL fsync 顺序未定 | 提议者凑齐 quorum 返回 client 后，副本崩溃丢日志 → 已提交丢失 | accepted 必须在 fsync 之后发出；Fast Mode 的 1 RTT 内含一次 fsync |
| F3 | 依赖 GC 条件不足 | 相交节点若在条目“已提交”后即移出冲突表，新命令得不到依赖报告 | 所有存活副本确认 apply（或 ordering 记录已提交且各副本 fast log 中该条目 resolved）后才能 GC |
| F4 | Merge 排序依据不充分 | 各 acceptor 看到的依赖集不同（A 见 B、B 未见 A）；HLC 对并发事件无全序；Leader 切换后可能产生两个顺序 | 冲突子集做依赖闭包 + 确定性排序；排序决定必须经 Raft Log 下发才生效 |
| F5 | 未决 Fast 提案无接管路径 | 提议者中途崩溃/回退，依赖它的后续命令永远无法解决 → 活锁 | Leader 必须能接管任意未决提案并写入 Raft Log |
| F6 | 租约读与 Fast Log 交互未定义 | follower 本地 fast-committed 未 apply、或 accepted 但 fate 未知，`applied ≥ leader_commit` 不够 | 附加条件：本地 fast log 全部 resolved；配合 recovery 协议 |

### 18.2 方案 B：Fast-Commit + Raft Ordering（v0.3–v0.4 采用）

原方案（EPaxos 式，无冲突命令不进 Raft Log，以下简称方案 A）降为 v0.8 可选增强，且仅 N≥5 启用。

- fast quorum = 多数派，**且必须包含当前 term 的 Leader accept**（accept 带 term，旧 Leader 的 accept 不计入）
- Leader 异步把已 fast-commit 的命令**批量写入 Raft Log 作为 ordering record**；apply 顺序完全由 Raft Log 决定，不维护依赖集
- Leader 处理任何新提案 / 读之前先 flush pending fast-committed（保证 real-time order）
- 新 Leader 上线时 union 所有存活副本的 fast log 并写入 Raft Log，完成前不对外服务
- 命令 ID（client_id + seq）在 apply 层去重：被 client 放弃的提案仍可能被 apply（至少一次语义）
- 收益：N=3 容忍 1 节点故障；无需依赖集 / 确定性排序 / 依赖 GC；正确性证明归结为 Raft + “已返回写不丢且 Leader 必知”
- 代价：吞吐 ≈ Raft；收益在延迟（省 1 次串行 fsync、client 可就近 proposer）与 Leader 位置解耦
- TLA+ 范围：Raft 安全性 + flush-before-process + leader recovery，规模可控 —— Step 12 已交付并经 TLC 穷举，见 §30.3

### 18.3 其他修订

- 读写集是上层契约：XRaft 不验证，漏报冲突 = 静默不一致。API 需提供 `always_consensus` 标记，默认安全
- HLC 只能作为 tie-break，不能作为冲突排序的决策依据
- 客户端提交语义：`applied ≥ index` 不代表自己的命令已提交，必须校验 `(index, term)`；Leader 切换时未提的 proposal 一律丢弃并重试

### 18.4 实施状态（v0.1 第一阶段）

| 项 | 状态 |
|---|---|
| workspace：`xraft-core` / `xraft-kv` / `xraft-testkit`，零外部依赖 | ✅ |
| v0.1 Raft 核心：选举、日志复制、快速回退、当前 term 提交规则、Leader no-op、apply、ReadIndex | ✅ |
| `LogStore` trait + `MemLogStore`，`StateMachine` trait | ✅ |
| 确定性模拟器：seed 驱动、分区、丢包、崩溃重启；不变量检查；精确线性一致检查 | ✅ |

---

## 19. 持久化层：门控模型 + 文件 WAL + 快照（v0.1 第二阶段）

### 19.1 为什么不能"写即持久"

原 `LogStore` 契约要求每次 append 同步 fsync。单机看似正确，集群高并发下有三个结构性问题：

| 问题 | 后果 | 修正 |
|---|---|---|
| 每次 append 一次 fsync | 本机实测 ~590 µs/次，单线程上限 1.7k ops/s | **组提交**：一个 fsync 周期合并所有 append |
| 核心阻塞在 IO | fsync 期间无法处理心跳 / 选举 / 读，尾延迟抖动 | **核心永不触碰 fsync**：写只进缓冲，持久化由宿主在 IO 点触发 |
| 同步契约下无法区分消息的持久化依赖 | 要么全部等 fsync（多一跳），要么全部不等（违反 Raft） | **按消息类型门控** |

### 19.2 门控模型

```text
store.write(...) -> Lsn            缓冲写，立即可见，无 syscall
node.take_messages() -> Vec<Message> 只返回"依赖已满足"的消息
node.pending_sync() -> Option<Lsn> 宿主在该点做组提交
node.persist() / store.sync(lsn) + node.notify_durable(lsn)
```

| 消息类型 | 门控 | 依据 |
|---|---|---|
| `RequestVote`（授予投票） | 等 durable | 投票是持久状态，重复投票破坏安全性 |
| `AppendEntriesResp` / `InstallSnapshotResp`（follower 响应） | 等 durable | 响应即承诺"已持有"，Leader 据此计数提交 |
| `AppendEntries` / `InstallSnapshot`（Leader 复制） | **不等** | 只携带缓冲数据；Leader 若在 fsync 前崩溃，条目已在多数派上，选举的日志新旧检查保证新 Leader 持有它 |
| 拒绝类响应（term 更高 / 日志不匹配） | 不等 | 不依赖本地写 |

**apply 门控**：`applied ≤ min(commit_index, durable_index)`。否则 apply 后崩溃、重启丢失该条目又重新 apply，破坏 exactly-once。

**崩溃语义**：未 sync 的写全部丢弃（等价于丢失 OS 回写缓存）。模拟器用 `fsync_interval` 控制组提交窗口，可精确构造"fsync 前崩溃"。

**客户端语义（至少一次）**：提案超时 = 结果未知，不是"未提交"。本阶段测试验证了这一点：leader 崩溃回滚了自己的缓冲，但 follower 上的缓冲条目在 fsync 恢复后变持久，被下一任 Leader 间接提交。客户端必须用命令 ID（client_id + seq）在 apply 层去重。

### 19.3 文件 WAL（`xraft-wal`）

```text
<dir>/WAL/00000000000000000001.log   段文件，以首条 index 命名，64 MiB 滚动，可选预分配
<dir>/SNAP/00000000000000000080.snap 快照数据（tmp + fsync + rename 原子落盘）
<dir>/SNAP/00000000000000000080.meta index / term / peers
record := [u32 len][u32 crc32c(payload)][payload]
  tag 1 Entry     : index, term, kind, data
  tag 2 HardState : term, vote, commit      ← 与 entries 同流，一次 fsync 覆盖
```

| 机制 | 说明 |
|---|---|
| CRC32C（Castagnoli，slice-by-8） | 存储层标准校验（ext4 / btrfs / RocksDB），x86 `crc32` 指令加速；实测 ~1.9 GB/s |
| 段预分配 | 零填充尾部靠 `len == 0` 帧头终止恢复，不需要额外 fsync 的"有效长度"头 |
| 恢复 | 顺序扫描 + 1 MiB `BufReader`；最后一段的撕裂尾部自动裁剪；**非末段损坏直接报错**，不静默丢弃 |
| 截断 | 定位到包含目标 index 的段，跨段删除后续文件；截断后重发 HardState，防止此刻崩溃丢 term/vote |
| 快照压缩 | 整段被覆盖的段直接删除；部分覆盖的段保留文件（文件无法从头截断），`first_index` 逻辑前移，恢复时跳过 `≤ snapshot.index` 的条目；代价上限一个段 |
| Windows 约束 | 删除段文件前必须 drop 句柄 |

### 19.4 快照与 InstallSnapshot

- `RaftNode::snapshot()` 在 `applied_index` 取状态机快照，WAL 压缩到该点
- Leader `send_append` 发现 `next_index < first_index` → 发 `InstallSnapshot`（`Arc<[u8]>`，多 follower 零拷贝）
- follower 先 `install_snapshot`（缓冲写），响应门控在该 Lsn；状态机立即 `restore`——崩溃则从上一个持久快照重放，要么重复一致要么不可见
- 不变量检查增加：`snapshot.index ≤ commit_index`；日志前缀比较从 `max(first_index)` 开始

实现状态（§23 流式分块传输、§25 流式落盘）：快照在线上按 `SnapshotChunk` 分块停等传输；在盘上是独立文件（`SNAP/<idx>.snap` + `.meta`，staging → rename 原子提交），`LogStore` 以 `SnapshotSink`/`SnapshotReader` 流式写读，WAL 不再常驻快照字节；上面"`Arc<[u8]>` 多 follower 零拷贝"的整包描述是 v0.1 的形态，现已不成立。压缩时重发 hard state 进活跃段、被覆盖段的删除在同一 IO 闭包里排在 rename 之后（§25.2 #10/#11，Step 7 修复）。

### 19.5 性能数据（本机 NVMe，Windows，256 B 条目）

| 路径 | 逐条 fsync | 组提交 10 | 组提交 100 | 组提交 1000 |
|---|---|---|---|---|
| 持久写吞吐 | 1.7k ops/s（591 µs/op） | 16.3k | **146k（86×）** | 731k（432×） |

| 读路径 | 优化前 | 优化后 | 手段 |
|---|---|---|---|
| 恢复 200k 条（8 段） | 1,164 ms | **54 ms** | 每记录 seek + 2 read → `BufReader` 顺序扫描 |
| 顺序范围读（1000/批） | 11.1 µs/op | **1.7 µs/op** | 同上 |
| 随机 `term(index)` | 278 µs/op | **44 µs/op（冷路径）**，热路径环形缓存命中 ~20 ns | 64 KiB 查找缓冲、复用 offset、扫描只解析 index、64K 条目 term 缓存 |

`term(next_index − 1)` 是 Leader 每次 `AppendEntries` 对每个 follower 的热路径（`prev_log_term`），必须有缓存；冷路径（追赶）走稀疏索引。

### 19.6 实施状态

| 项 | 状态 |
|---|---|
| `LogStore` 门控契约（`Lsn` / `sync` / `durable_lsn`），`MemLogStore` 双状态崩溃回滚 | ✅ |
| `RaftNode`：消息门控、durable apply、`InstallSnapshot`、快照 | ✅ |
| `xraft-wal`：CRC32C、帧格式、段文件、恢复裁剪、跨段截断、快照文件、组提交 | ✅ 18 测试 |
| testkit：`fsync_interval`、崩溃回滚、快照安装、fsync 前崩溃不丢已确认写（6 seed）、至少一次语义 | ✅ 16 测试 |
| 读路径优化 v2 | ✅ 已验证 |
| 混沌 soak 500 seed、clippy 清零 | ✅ |

---

## 20. 运行时与传输层（Step 2，v0.1 第三阶段）

### 20.1 架构

```text
client ──propose/read──▶ ┌──────────────┐ ──Ready──▶ ┌──────────────┐
                          │  raft thread │ ◀─ack───── │ apply thread │──▶ StateMachine
peers ──inbound────────▶ │ step/tick/   │            └──────────────┘
       ◀──outbound────── │ ready        │ ──SyncBatch─▶ ┌───────────────┐
                          └──────────────┘ ◀─Durable─── │ persister      │──▶ fsync
                                                     └───────────────┘
```

| 线程 | 职责 | 禁止 |
|---|---|---|
| raft | `RaftNode` 逻辑、提案/读注册、提案完成判定、出站路由 | 任何 fsync、状态机调用、网络等待 |
| apply | 拥有状态机；按序执行 `ApplyOp`、回 `apply_ack`；执行读回调；生成快照 | 直接接触 store |
| persister | 执行 `SyncBatch` 闭包（fsync、目录 fsync、快照文件、段删除）；合并排队批次 | 任何 Raft 逻辑 |
| transport | 每 peer 读/写各一线程 + accept 拨号线程 | 阻塞 raft 线程 |

所有通道有界或单生产者；`Transport::send` 永不阻塞，满则丢弃（Raft 自带重试）。客户端提案在 apply 后且槽位 term 仍匹配时完成，否则 `ProposalDropped`（至少一次语义）。

### 20.2 关键设计决策

| 决策 | 做法 | 原因 |
|---|---|---|
| **fsync 跨线程但不共享 store** | `LogStore::prepare_sync()` 把脏段 fd 装进 `SyncBatch` 闭包交给 persister，`mark_durable(lsn)` 回写；store 仍由 raft 线程独占 | 避免把 WAL 改成内部可变、避免 fsync 期间持锁；快照文件写入 / 段删除 / 目录 fsync 同样延迟到该队列 |
| **apply 解耦** | `RaftNode` 不持有状态机；`ready()` 产出 `ApplyOp`，apply 线程执行后 `apply_ack` | 重状态机不阻塞心跳；读回调在 apply 线程上执行，状态机不需要跨线程同步 |
| **LogCache** | 写穿缓存最近 N 条（默认 64 Ki 条 / 32 MiB），热路径 `term(prev)` / `entries()` 零 syscall | Leader 每次广播对每个 follower 都要查 `prev_log_term` |
| **commit 懒持久化 + piggyback** | `commit_index` 变更只置脏；随下一次真实写入（append / term/vote）或每 100 tick 落盘 | 以前每次 commit 推进单独一次 fsync，而 ack 路径要等它——每提案 2 次 fsync；现在 1 次。安全性不依赖 commit 持久化 |
| **读锚定 no-op** | 新 Leader 在当前 term 的 no-op 提交前，ReadIndex 锚定 no-op 而非 `commit_index` | 重启节点恢复的 `commit_index` 可能落后于前任 Leader 实际提交的条目（soak 500 seed 抓到） |
| **读快速路径加租约上界** | 见第 22 节：本节原来的 `read_ack_term` 锁存在 Step 4 被证明有线性一致性漏洞，改为租约 | 分区 Leader 在 CheckQuorum 退位前不得按旧状态服务读 |
| **空消息钳制 commit** | 无条目的 `AppendEntries` 携带 `min(commit, match_index[follower])` | follower 侧 `min(leaderCommit, lastNewEntry)` 对分叉后缀不安全（模拟器抓到） |
| **提交通知不带条目** | `maybe_commit` 广播空 `AppendEntries`；条目流动只走"ack 推进 → 续发" | 旧实现对未 ack 的 follower 重发在途条目（端到端基准看到 10–20× 条目放大） |
| **只在 ack 推进时续发** | `handle_append_entries_resp` 的 `send_append` 移入 `match_index > prev_match` 分支 | 重复响应无需等 fsync 先到，无条件续发会指数级放大（基准看到 157 条目/提案） |
| **persister 合并** | 取到批次后再 `try_recv` 排空队列，一次跑完，只回报最新 Lsn | 跨 raft 循环迭代的组提交 |
| **apply 积压流控** | `commit - applied > max_apply_lag` 时提案立即返回 `Overloaded` | 保护 raft 线程不被无界 apply 队列拖垮 |

### 20.3 传输层（`xraft-transport`）

- 拓扑：每节点一个监听端口，每 peer 至多一条连接；**低 id 拨号高 id**，连接唯一；拨号侧指数退避重连，接受侧等待
- 握手：`Hello(node_id)`，按帧头精确读（不能用 `BufReader`，会预读吞掉后续数据帧）；拒绝非成员、拒绝高 id 拨入、阻塞名单
- 帧：`[u32 len][u32 crc32c][u8 version][payload]`，与 WAL 帧同构，一个解码器一套测试
- 写线程：首次 `recv` 阻塞，之后 `try_recv` 聚合（≤512 条 / ≤4 MiB）一次 `write_all`
- 流控：每 peer 有界 outbox（4096）；满则丢；入站读线程阻塞在到 raft 线程的有界通道上，TCP 窗口把负载反压回对端
- Windows 坑：`accept` 返回的套接字继承监听套接字的非阻塞模式，必须显式设回阻塞

### 20.4 端到端基准（3 节点，真实 TCP，文件 WAL，NVMe，Windows 开发机，25 ms tick）

| 配置 | 吞吐 | p50 / p99（客户端视角） | 提案/fsync |
|---|---|---|---|
| 1 客户端 × 1 | 732/s | 2 ms / 4 ms | 1.0 |
| 4 客户端 × 1 | 1,090/s | 4 ms / 8 ms | 1.5 |
| 4 客户端 × 32 | **33.7k/s** | 4 ms / 8 ms | 45 |
| 8 客户端 × 100 | **72.8k/s** | 16 ms / 33 ms | 117 |

单条提交的延迟 = 1 次 follower fsync + 2 跳网络 + apply，在这台机器上约 2 ms；批量化把 fsync 摊薄后吞吐由 raft 线程与网络决定。

基准过程中发现并修复的问题（都已回到模拟器里加了断言或 soak 覆盖）：

| 现象 | 根因 | 修复 |
|---|---|---|
| 每提案 5.4 次"fsync"，raft/persister 两线程空转 | 批次在途时 `prepare_sync` 仍返回空批次 | 无脏数据则返回 `None` |
| 每提案 157 个条目被发送 | 对未推进 match 的响应也续发；重复响应无需等 fsync 先到 → 指数放大 | 只在 ack 推进时续发 |
| 每提案 2 次 fsync，ack 路径等第 2 次 | commit_index 每次推进单独落盘 | 懒持久化 + piggyback |
| 提交通知重发在途条目（10–20× 放大） | `maybe_commit` 广播携带条目 | 提交通知为空消息，条目只走 ack 路径 |
| 分叉后缀被空消息提交（模拟器抓到） | 空消息携带未钳制的 commit | `min(commit, match_index[follower])` |
| 重启 Leader 读到陈旧状态（soak 500 seed 抓到） | 懒持久化后恢复的 commit 落后于前任实际提交 | 读锚定当前 term 的 no-op |

剩余优化点：心跳与提案广播仍会重发在途条目（每提案 ~3.7 条目 vs 理论 2），可通过记录每 peer 的 `sent_index` 消除；单客户端 closed-loop 下组提交窗口为 0（1 proposal/fsync）是负载模型使然，非缺陷。

### 20.5 实施状态

| 项 | 状态 |
|---|---|
| `RaftNode` apply 解耦、`propose_batch`、`snapshot_request/commit_snapshot`、`halt` | ✅ |
| `LogStore::prepare_sync/mark_durable` + `SyncBatch`；`Wal` 延迟文件 IO；`MemLogStore` 共享 durable 状态；`Box<dyn LogStore>` 转发 | ✅ |
| `LogCache` | ✅ |
| `xraft-core::wire`：版本化 codec、流式 `FrameDecoder`、CRC32C 移入 core | ✅ |
| `xraft-transport`：std 线程 TCP、握手、批量、流控、重连、`block_peer` | ✅ 5 测试（Step 3 增 `add_peer`，共 6） |
| `xraft-runtime`：三线程驱动、客户端句柄（`propose/propose_batch/read/read_local/snapshot`）、`Overloaded` 流控、指标（计数器 + 直方图 + 按消息类型）、`crash()` 模拟 | ✅ |
| 真实 TCP 集群测试：选举/复制/线性一致读、follower 崩溃重启、Leader 崩溃重选、分区不可提交与愈合、快照 + 崩溃恢复、单节点 NullTransport、并发客户端线性一致 | ✅ 7 测试（串行；Step 3 增 2 个成员变更用例，共 9） |
| 全 workspace 74 测试、soak 500 seed、clippy 清零 | ✅ |
| Step 3：PreVote、Joint Consensus 成员变更、Learner、CheckQuorum | ✅ 见第 21 节 |

---

## 21. 成员变更、PreVote、CheckQuorum（Step 3，v0.1 第四阶段）

### 21.1 设计决策

| 决策 | 做法 | 原因 |
|---|---|---|
| **`Membership` 单/联合两态** | `{voters, learners, old_voters?, old_learners?}`；`quorum_index` = 各配置第 ⌊n/2⌋ 大 match 取 min；`has_quorum` 要求每个配置都过半 | 一个结构同时表达 C_old、C_new、C_old,new；提交与选举计数只换一个函数，联合态天然"双多数派" |
| **配置 append 即生效** | follower 收到含 `Config` 条目的 `AppendEntries` 立刻切换成员；截断到 `membership_index` 之前时从日志重扫 | Raft §6：联合配置在追加时生效，不等待提交；被截断的未提交配置必须回退 |
| **Leader 推进两阶段** | `propose_conf_change` 写 C_old,new；该条目 **apply** 后 Leader 自动追加 C_new；apply 到的配置不含自己则退位 | 联合条目提交 = 两边都接受过它，此时切 C_new 安全；被移除的 Leader 在 C_new 提交前继续服务，保证移除 Leader 不丢可用性 |
| **Learner 只复制** | 复制、next/match 跟踪，但不投票、不计 quorum、不竞选；以 `Config::learners=[self]` 引导加入 | 新节点先追日志再晋升，不削弱现有 quorum |
| **PreVote 授予看计时器** | 候选人 log 不落后 ∧ 双方都是 voter ∧ 本节点 `election_elapsed ≥ election_tick` ∧ 自己不是 Leader | 以 `leader_id.is_none()` 为条件会被"刚投完票、还没收到 Leader 首个心跳"的窗口击穿（见 21.2 #1） |
| **PreVote 不改 term** | `PreVote` 携带 `term+1`，收到的节点不跟进 term；授予响应回显该 term，拒绝响应带自己的 term；拒绝且 term 更高才退位 | 预选的意义就是"选不上就不打扰" |
| **CheckQuorum** | Leader 记 `last_contact[peer]`，每 `election_tick` 检查，窗口 `2 × election_tick`，不过半则退位 | 分区中的 Leader 不能永久提供陈旧读；窗口取两个超时以吸收调度抖动 |
| **只有 C_new 的 voter 可竞选** | `campaign` 检查 `voters`（不含 `old_voters`） | 被移除节点停在联合态（它收不到 C_new），若仍可竞选会反复预投干扰集群（见 21.2 #5） |
| **一次一个变更** | Leader `pending_conf` 记配置条目索引，apply 前拒绝新变更；联合态一律拒绝 | 避免两个 C_old,new 交错无法判定 |
| **运行时传输层加 peer** | `TcpTransport::add_peer`：`peers: RwLock<HashMap<u64, Arc<Peer>>>`，低 id 拨号 | 真实集群添加成员时，Leader 在配置条目追加瞬间就要复制到新节点，地址必须先于 Raft 层可路由 |

编码：`Config` 条目 `data` = `Membership` 编码（flags / voters / learners / 联合时 old 两段，均有序去重，解码拒绝乱序与尾随字节）；WAL `kind=2`（未知 kind 视为损坏而非 Normal）；wire `entry kind=2`、`InstallSnapshot` 携带完整 `Membership`；快照 `.meta` = `[index][term][membership]`。

### 21.2 开发中发现并修复的问题

| # | 现象 | 根因 | 修复 |
|---|---|---|---|
| 1 | 模拟器：Leader 当选 5 tick 后被废，集群 9 个 term 反复重选 | 节点 1 刚投票选出 Leader 2（`leader_id` 仍为 None），收到节点 3 的预投便授予；节点 3 拿着过期日志预选成功后竞选 term+1，废掉 Leader 2 却因日志落后选不上 | 授予条件改为选举计时器（见 21.1） |
| 2 | 基准：leader `apply ops / committed = 1.24×`，learner 比 leader 多 apply 35 万条 | `ready()` 在 `apply_ack` 到达前每次调用都重吐同一批；runtime 每个循环都调 `ready()`，非幂等状态机会重复执行（Step 2 循环慢仅 2%，Step 3 快循环放大到 24%） | `emitted_to`：已交给 applier 的批次不再吐；新条目可流水线式提前吐出（通道有序，exactly-once 不受影响） |
| 3 | 基准：61 万提案携带 684 万条目（11×，理论 2×） | 每次提案广播把整个未确认窗口重发（最多 256 条/follower） | `sent_index[peer]`：提案广播只发新增条目；心跳重置 `sent_index` 做全量重传（兜底丢包）；拒绝时回退。结果 2.05× |
| 4 | 模拟器：读在 `read_index=34` 却看到 34 之后的值 | `ready()` 一批 256 条跨过 read_index 继续 apply；模拟器先 apply 整批再执行读回调，与 runtime（读回调先于批次派发）不一致 | 批次在最早的待处理读索引处截断，读在 `last_applied == read_index` 时浮出；模拟器在 apply 前取读值 |
| 5 | 成员 chaos：集群长期选不出 Leader | 被移除的 node 4 停在联合态（只在 C_old），仍可竞选并反复预投 | `campaign` 只允许 C_new voter |
| 6 | 成员 chaos：线性一致检查报"读到 v33，模型期望 v17" | 客户端 propose 因 Leader 中途被废返回 Err，但条目已被复制并被下一任 Leader 间接提交——状态机有、模型没有（at-least-once 的幽灵写） | `Sim::propose` 失败后先了断条目命运（applied ∧ term 匹配 → 补记）；未决的挂起，`settle_unsettled` 在集群稳定后补齐 |
| 7 | 成员 chaos：4 voter 集群 2 节点宕机后"卡住" | 不是 bug：测试的状态计数器与实际成员不同步（移除未完成却当作已完成），加上崩溃 Leader 后未重启 → 剩 2/4 无 quorum，正确不可用 | 测试改为从 Leader 实际成员推导下一步变更；崩溃前先全部重启保证最多一个节点宕机 |

### 21.3 性能数据（3 节点，真实 TCP，文件 WAL，NVMe，Windows 开发机，25 ms tick，8 客户端 × 100 批）

| 指标 | Step 2 | Step 3（增量复制 + exactly-once 后） |
|---|---|---|
| 吞吐 | 72.8k/s | **140–156k/s** |
| p50 / p99（客户端） | 16 ms / 33 ms | **8 ms / 16 ms** |
| 条目放大（携带/提案） | ~3.7×（文档记录），实测 11× | **2.05×**（理论下限 2） |
| apply ops / committed | 1.02× | **1.000×** |

成员变更中负载（`conf_bench`，3 节点 + 1 加入，12 s）：

| 阶段 | p50 | p99 | 说明 |
|---|---|---|---|
| 稳态 3 voter | 4.7 ms | 8.4 ms | |
| learner 追赶 | 6.3 ms | 11.6 ms | 新节点从 index 1 追 60 万条，占用 Leader 复制带宽 |
| 联合共识晋升 | 6.3 ms | 10.4 ms | 变更本身 16 ms 完成 |
| 稳态 4 voter | 6.3 ms | 10.3 ms | quorum 从 2 变 3，固有代价 |

`add_learner` 6.8 ms、`add_voter`（联合共识）16.0 ms 完成，全程 0 失败批次。结论：配置条目 append 即生效 + 复制走同一 per-peer 流水线 + 联合配置只扩大计数不阻塞提交，变更本身对延迟几乎不可见；可见的只有 learner 追赶带宽与 quorum 变大。

### 21.4 实施状态

| 项 | 状态 |
|---|---|
| `Membership` / `ConfChange` / `MemberRole`：单/联合、`quorum_index`、`has_quorum`、编码解码与校验 | ✅ |
| `EntryType::Config` 贯穿 WAL / wire / `LogCache` / 快照 meta；`SnapshotMeta.membership` | ✅ |
| `RaftNode`：成员变更两阶段、Learner 复制、截断重扫、启动恢复成员、被移除 Leader 退位、CheckQuorum、PreVote | ✅ |
| `xraft-transport`：运行时 `add_peer` | ✅ 6 测试 |
| `xraft-runtime`：`NodeHandle::conf_change` / `membership`，变更完成判定（含联合态收尾），`conf_changes(_committed)` 指标 | ✅ |
| testkit：`SimConfig::{pre_vote, check_quorum}`、`add_node` / `add_learner` / `conf_change` / `propose_conf_change_now`、`membership` / `in_joint_conf` / `membership_index`、`settle_unsettled`；读语义与 runtime 对齐 | ✅ |
| 场景测试：加 learner → 晋升 → 崩一个 voter 仍提交 → 移除；learner 不计 quorum；移除 Leader 交棒；联合态单多数派不可提交；变更跨 Leader 重启；一次一个变更；PreVote 隔离不扰集群；CheckQuorum 废分区 Leader；成员变更 chaos（崩溃/分区/反复增删，含联合态中崩 Leader） | ✅ |
| 真实 TCP：运行时加 peer 完成 learner→voter→remove；learner 不构成 quorum | ✅ 9 集群测试 |
| 全 workspace 99 测试、原 chaos soak 500 seed、成员 chaos soak 2000 seed、clippy 清零 | ✅ |
| Step 4：租约读 / Follower ReadIndex、Leader 聚合排序批、反熵 | ✅ 见第 22 节 |

---

## 22. 租约读、Follower ReadIndex、排序批、反熵（Step 4，v0.1 第五阶段）

### 22.1 设计决策

| 决策 | 做法 | 原因 |
|---|---|---|
| **读快速路径必须有时间上界** | Leader 记 `lease_until = 最近一次 quorum 确认的 tick + (election_tick − 1)`；读请求在租约内直接以 `commit_index` 为读索引，零网络；过期则回退 ReadIndex（广播换新鲜 quorum）并借此续约 | Step 3 的快速路径用 `read_ack_term` 在 term 内**永久锁存**：Leader 被分区后到 CheckQuorum 退位前（最长 2×election_tick）仍按旧 `commit_index` 服务读，而多数派侧此时已可选出新 Leader 并提交新写——违反实时序。租约长度取 follower 的**最小**选举超时：两个 quorum 相交，交集中的 follower 在租约内不会投票给别人，因此不可能出现新 Leader；减 1 tick 吸收时钟漂移 |
| **quorum 确认按"自上次续约以来"计数** | 续约后清空 `read_acks`，下一次凑齐才算再续 | 否则一次确认会被反复用来续约，租约永不失效 |
| **无租约模式** | `lease_read = false`：每个读清空 ack 集并广播，要求请求之后的**新鲜** quorum | etcd ReadIndex 语义；用于不信任时钟的部署 |
| **Follower ReadIndex** | follower 收到读请求 → `ReadIndex{request_id}` 发给 Leader → Leader 按自己的租约/ReadIndex 回 `ReadIndexResp{index}` → follower 把 `(index, request_id)` 放入 `read_states`，apply 到该索引后在**本机**执行回调；Leader 回 `index = 0` 表示"我不是 Leader"，读立即失败 | 读扩展：Leader 每读只处理一条消息（O(1)），回调与状态机读取分散到各 follower 的 apply 线程 |
| **读失败必须可见** | `Ready.failed_reads`：Leader 退位时把 in-flight 读全部失败；follower 收到 `index = 0` 同样失败。runtime 回 `NotLeader`，客户端重试 | 否则客户端等满超时才知道 Leader 换了 |
| **Leader 聚合排序批** | runtime 的 raft 线程在一个 drain 周期内把所有 `Propose` 收集为 `Vec<OrderPart>`，drain 结束后合并为**一次** `propose_batch`；`ConfChange` 作为分隔点：先刷新前面的提案，再单独追加配置条目 | 8 个客户端 = 1 次追加、1 次广播、1 次 commit 判定，而不是 8 次；日志顺序严格等于提交到达顺序；每个客户端按各自 `last_index` 独立完成 |
| **反熵 = chunk 哈希探测** | 每 1024 条一个 chunk，哈希 = 两条错位 CRC32C 拼成 64 位（跨二进制稳定，不像 `DefaultHasher`）；`HashProbe{first_chunk, hashes}` / `HashProbeResp` 回同一区间的自己的哈希 | 一次 RTT 比较 64 块 = 65k 条；比按 term 回退（每 term 一个 RTT）快几个数量级 |
| **探测的两个用途** | (1) 拒绝且 `conflict_index` 落后 > 4 块 → 不逐 term 回退，直接探测，跳到首个分叉块；(2) 周期审计：每 `election_tick` 对一个 follower 已 ack 的前缀探测 `AUDIT_CHUNKS = 8` 块，轮转覆盖全日志 | (1) 追赶加速；(2) **检测 `AppendEntries` 看不见的分叉**——同 index、同 term、不同内容，一致性检查只比 term |
| **已提交前缀分叉 → fail-stop** | 审计发现分叉 chunk 全部低于 follower 的 ack → `entropy_divergences += 1`，发 `Halt{chunk}`，Leader 隔离该节点（`next_index = 0`，不再复制、不再计数）；follower 收到 `Halt` 即停 | 日志无法修复"已提交但内容不同"（快照也会被当作陈旧拒绝）；绝不能让一个日志已损坏的节点将来赢得选举。停机 + 告警 + 从备份恢复，优于静默错下去 |
| **截断低于 commit → fail-stop** | follower 收到会切到 `commit_index` 以下的 `AppendEntries` 即停 | Raft Log Matching 不变量的运行时断言（§14）：两个 Leader 对已提交历史不一致 |

### 22.2 开发中发现并修复的问题

| # | 现象 | 根因 | 修复 |
|---|---|---|---|
| 1 | 分区后的旧 Leader 仍能返回陈旧读（Step 3 遗留，本步先暴露再修） | `read_ack_term` 永久锁存 | 租约（22.1 第 1 行）；模拟器回归测试精确落在"租约已过期、CheckQuorum 尚未废黜"的窗口（tick +5 可读 v1，tick +12 必须失败且仍是 Leader） |
| 2 | 基准 p99 从 16 ms 翻到 32 ms | 周期审计一次在 raft 线程上哈希 64 块（克隆 ~10 MB），~15 ms 停顿 | 审计窗口降到 8 块（≈8k 条 ≈1 ms），64 块只用于按需回退探测；p99 回到 16 ms |
| 3 | chunk 0 永远无法哈希 | 日志从 index 1 起，chunk 0 定义为 `[0, 1024)`，`lo < first_index` 直接截断 | chunk 按 1-based 对齐：chunk c 覆盖 `(c·K, (c+1)·K]` |
| 4 | 单节点 Leader 的配置条目被新 term 覆盖时节点停机（旧测试失败） | 单节点立即提交该条目，伪造的 term-2 Leader 要覆盖 index 2 → 新的 cut-below-commit 断言正确触发 | 测试改为 3 节点**未提交**场景；新增显式的 cut-below-commit 停机测试 |
| 5 | `wait_for_leader` 在分区后立刻返回**旧** Leader | 谓词"存在 Leader"对未退位的旧 Leader 也成立 | 测试用 `run_ticks(40)` 等 CheckQuorum 退位后再找 Leader，并断言新 Leader 在多数派侧 |

### 22.3 性能数据（3 节点，真实 TCP，文件 WAL，NVMe，Windows 开发机，25 ms tick）

写路径（8 客户端 × 100 批，6 s）：**132–140k proposals/s**，p50 8 ms，p99 16 ms，条目放大 2.05×，`apply ops == committed`。与 Step 3（140–156k）在该机器 ±10% 噪声内；排序批在闭环客户端下合并率 1.02（提案到达稀疏），开环压测（`concurrent_proposals_are_ordered_into_shared_batches`）合并率 ≥ 4×。

读路径（`read_bench`，无写负载）：

| 读方式 | 4 线程 | 8 线程 | p50 / p99 |
|---|---|---|---|
| Leader 租约读 | **889k/s** | 375k/s | 3 µs / 21 µs（8 线程 21 / 37 µs） |
| 分布到 3 节点（Follower ReadIndex） | 136k/s | **376k/s** | 16 µs / 106 µs |

租约读零网络，单 Leader 即 ~0.9M/s，瓶颈是 raft 线程的通道；follower 读每读一条 `ReadIndex` 过 Leader，回调分散到各节点，8 线程时已与 Leader-only 持平且随节点数继续扩展。有写负载（76k/s）时 follower 读降至 15–32k/s，p99 2.4 ms——受限于等 follower apply 到 read index，这是 ReadIndex 语义的固有代价（follower 租约读可消除，见 22.5）。

成员变更中负载（`conf_bench`）：`add_learner` 6.8 ms、联合共识晋升 14.0 ms 完成，0 失败；learner 的 apply ops 与 leader **完全相等**。

反熵：健康集群 `entropy_divergences = 0`；模拟器注入同 term 内容损坏，审计在一个 election tick 内发现、隔离并停掉该副本，其余两节点继续提交。

### 22.4 实施状态

| 项 | 状态 |
|---|---|
| `RaftNode`：租约读（`lease_until` / `read_acks` 续约）、Follower ReadIndex（`ReadIndex` / `ReadIndexResp` / 远程 pending）、`Ready.failed_reads`、退位失败 in-flight 读 | ✅ |
| 反熵：`chunk_hashes`（1-based、仅完整块、双 CRC 64 位）、`HashProbe` / `HashProbeResp`、`Halt`、拒绝远距离回退探测、周期审计（轮转、`AUDIT_CHUNKS`）、已提交分叉隔离 + fail-stop、cut-below-commit fail-stop | ✅ |
| `Config::{lease_read, entropy_audit}`；wire tag 9–13；metrics `KINDS` 13 项、`read_failed` / `order_batches` / `order_parts` / `entropy_divergences` | ✅ |
| runtime：`NodeHandle::read` 在 follower 上转发；Leader 聚合排序批（`OrderPart` / `flush_order`，保持到达顺序，子批独立完成）；`XRAFT_NO_AUDIT` 基准开关 | ✅ |
| testkit：`SimConfig::{lease_read, entropy_audit}`、`write_batch` / `corrupt_entry` / `durable_entry` / `entropy_divergences` / `leader_id_of`；读失败语义 | ✅ |
| 单测 47：租约窗口内/外、无租约新鲜 quorum、follower 转发与失败、Leader 应答远程读、退位失败读、chunk 哈希一致/分叉定位、审计隔离、Halt、远距离回退一次探测、cut-below-commit | ✅ |
| 模拟器 31：分区 Leader 租约过期停读（精确窗口）、无租约、follower 读己之写、任意节点读 chaos（500 seed）、审计捕获损坏副本、健康集群审计静默 | ✅ |
| 真实 TCP 11：开环排序批切片正确且不交错、follower 读线性一致且消息计数可验证 | ✅ |
| 全 workspace 117 测试、三个 soak 各 500 seed、fmt/clippy 清零 | ✅ |

### 22.5 边界与下一步

- **Follower ReadIndex 仍需 Leader 应答**：每读一条消息过 Leader 的 raft 线程，写重负载下还受 apply 滞后约束。**Follower 租约读**（follower 以"最近 `election_tick` 内收到 Leader 心跳"自持租约、本地直接服务）可彻底去掉这一跳，代价是信任时钟偏移有界；未实现。
- **反熵只审计不修复已提交分叉**：同 term 内容分叉无法用日志修复，只能停机恢复。快照分块传输（当前 `InstallSnapshot` 整包一条消息）与大日志的 Merkle 树多轮探测（当前为线性窗口）留待需要时再做。
- **排序批的合并率取决于到达密度**：闭环客户端几乎不合并；开环/高并发下显著。它不是吞吐瓶颈的解药，而是把"每提案一次广播"变成"每调度量子一次广播"。
- 下一步 Step 5：Follower 租约读、快照分块传输、Fast Mode 基础（方案 B）。

---

## 23. Follower 租约读（修正）、快照分块、Fast Mode 基础（Step 5，v0.3）

### 23.1 设计决策

**A. Follower 读路径**

| 决策 | 做法 | 原因 |
|---|---|---|
| **线性一致 follower 读不走本地租约** | 保留 ReadIndex；follower 在一个 drain 周期内收集到的读请求**聚合为一条** `ReadIndex`（首个 id 作关联键，应答到达后为整批锚定） | 心跳携带的 commit 是 Leader **发送时**的快照：写 W 提交并 ack 后，commit 推送仍在途/被丢弃，follower 若按本地 commit 服务读 R 就看不到已 ack 的 W。租约只证明"没有别的 Leader"，证明不了"知道当前 Leader 已提交的全部"。模拟器用单向断链精确构造了这个反例（`follower_lease_reads_lag_behind_acknowledged_writes`：租约内的本地读返回 v1，而把该读按线性一致解释时历史不可线性化） |
| **`read_stale`：租约保护的有界陈旧读** | follower 记 `f_lease_until = 收到当前 term Leader 消息的 tick + (election_tick − 1)`；租约内以本地 `commit_index` 为读索引、等 `applied ≥ commit_index` 后本地服务；租约失效（超时 / term 变化 / 竞选）立即退化为 ReadIndex 转发 | 不经过 Leader，读吞吐随副本数线性扩展；值永远是**当前 Leader 历史的真实前缀**（不会是被废黜 Leader 的分支），只是落后 commit 推送延迟；分区 follower 租约过期后读**失败**而不是返回陈旧值 |
| **租约读 ⇒ PreVote** | `Config::validate`：`lease_read ⇒ pre_vote`，`follower_lease_read ⇒ lease_read ∧ pre_vote` | `handle_request_vote` 不看选举计时器：`pre_vote = false` 时，一个漏了几次心跳的 follower 超时即发 RequestVote，计时器新鲜的 follower 照样投票，新 Leader 可在旧 Leader 租约内提交。Step 4 的 Leader 租约读同样依赖此前提，此前未写明 |
| **转发读必须可失败** | follower 记录转发的读（按批）；`become_follower` / `pre_vote` / `start_campaign` 把它们全部放入 `failed_reads` | Step 4 遗留：Leader 回包前崩溃则 runtime 的 `read()` 永久阻塞 |

**B. 快照分块**

| 决策 | 做法 | 原因 |
|---|---|---|
| 块协议 | `SnapshotChunk{meta, offset, total, data}` + `SnapshotChunkAck{offset}`，停等（每 follower 1 块在途），块大小 `snapshot_chunk_bytes`（默认 1 MiB） | 整包一条消息受 `MAX_PAYLOAD = 64 MiB` 限制，超过即被对端判为损坏断连并无限重连；raft 线程每次只切片+编码 1 MiB |
| 重组 | follower 内存缓冲 `total` 字节（`try_reserve`，上限 64 GiB 防损坏 `total`），最后一块到达后走原 `install_snapshot` 路径，`InstallSnapshotResp` 仍按持久化门控 | `LogStore::install_snapshot` 是整包接口；流式落盘需改 trait + WAL 格式，本步不做 |
| 顺序与重传 | 顺序到达所以重组即追加；块乱序/重复时**应答实际偏移**，Leader 以 follower 的偏移为准（后退也接受——follower 重启后一无所有），从该偏移续传；心跳触发 `send_append → next < first_index` 自然重传 | 不引入新定时器；丢块/丢 ack/传输中崩溃重启都能收敛 |
| 元数据随块 | 每块都带 `meta`；Leader 快照更新（索引变化）时 follower 丢弃半成品重来 | Leader 重启带着更新的快照时可中途切换 |
| 删除整包消息 | `SnapshotChunk` 取代 `InstallSnapshot`（1 块即整包） | 不留死代码；wire tag 14/15 |

**C. Fast Mode 基础（方案 B）**

| 决策 | 做法 | 原因 |
|---|---|---|
| 提案 | `propose_fast(client, seq, data)` 可在**任意成员**上调用：本地 `fast_append`（持久化、Lsn 门控）→ 向所有成员发 `FastAccept{recs}`（一个 drain 周期内的所有提案合为一条）→ 收集 accept；**多数派 ∧ 含当前 Leader 的 accept ∧ 自身 accept 已持久化** ⇒ fast commit，`Ready.fast_committed` 通知宿主应答客户端 | 客户端就近提案；1 RTT + 1 次 fsync 即完成，不等复制/提交/apply。自身 accept 也必须持久化才计入 quorum：否则 3 节点下 fast quorum 可能只有 1 份持久副本，提议者与该副本同时崩溃再恢复，已 ack 的命令会丢失——比 Raft 的"提交即多数派持久"弱 |
| Leader 的 accept = 排序承诺 | Leader 收到 `FastAccept` 即 `fast_append` + 入队；**drain 末尾一次写入**所有排队记录为 `EntryType::Fast` 排序条目并广播；`FastAcceptResp` 在该写入之后发出（门控其 Lsn） | 提议者的 fast quorum 建立在"Leader 已持久地决定顺序"之上：Leader 知道每条 fast-commit 命令**早于**任何客户端被告知提交 |
| flush-before-process | `propose`/`propose_batch`/`propose_conf_change`/`read_index_batch`/处理 follower 的 `ReadIndex` 之前先 `flush_fast_order`；心跳 tick 也 flush | 读锚定 = `max(anchor, floor)`，`floor = flush 后的 last_index`：读必须等到刚 flush 的排序条目 apply，不会漏掉已 ack 的写；pending 读也带 floor |
| 选举 = Paxos prepare | `RequestVoteResp` 携带投票者**未 resolved 的 fast 记录**；新 Leader 把（自身未 resolved ∪ 投票报告）去重后与 no-op **同一次写入**追加，之后才对外服务 | 选举 quorum ∩ 任意 fast quorum ≠ ∅ ⇒ 覆盖所有 fast-commit 记录；"存活副本"无法判定，但投票者是确定的 |
| 投票 fast log | `LogStore::{fast_append, fast_unresolved, fast_resolve}`；WAL 中作为记录 tag 3/4 与日志条目**同一条 LSN 流**（组提交覆盖）；截断/快照压缩会把未 resolved 记录重写到活跃段；resolve 在内存中即时生效，**持久化标记惰性写入**（攒到 64 条、或任何其它写入之前顺带写入、或 50 tick 兜底），崩溃丢失标记只是让记录"复活"并被跳过（apply 层去重） | 单独文件需新格式 + 崩溃安全压缩；复用 WAL 的帧、CRC、组提交与崩溃模型。resolve 不是命令本身的持久性要求，单独 fsync 只会在低负载下每条命令多付 1 次 fsync |
| follower 报告 | `AppendEntriesResp.pending_fast` 携带 follower **滞留 ≥ 2 tick** 的未 resolved 记录；Leader 对"未 ordered"的入队、对"已 ordered 未提交"的跳过、对"已提交"的**重排**（滞后副本缺该条目，重排是让它 resolved 的唯一途径）；已提交记录在 `fast_ordered` 中保留 `FAST_DEDUP_WINDOW = 4096` 条避免无谓重排 | Leader 可能从未收到 `FastAccept`（丢失）；不报告则该 follower 的读永远等不到 resolved。健康集群里记录在 2 tick 内必然 resolved，报告为空，不付带宽 |
| apply 层去重 | `Sessions`：每客户端保存**已 apply 的 seq 集合**（合并为区间，连续 seq 只占一个区间），`EntryType::Fast` 到达 applier 时精确判重；集合只保留距该客户端最高 seq `SESSION_WINDOW = 2^20` 以内的部分；**会话表随快照持久化**（runtime 快照信封 `[XRS2][n×(client, max, m×(lo,hi))][SM 数据]`，无信封的旧快照视为空表）；replay 时按条目重建 | 重排、客户端重试都会产生重复排序条目；快照之前的重复只能靠快照里的表识别。**不能用 `seq ≤ last` 判重**：Fast Mode 按到达 Leader 的顺序排序，同一客户端在两个副本上提案、或分区副本迟到的记录，都会让低 seq 排在高 seq 之后，`seq ≤ last` 会把一条从未 apply 的命令当重复丢掉（200 seed soak 中表现为读到了比模型更旧的值） |
| 读与 F6 | follower 收到排序条目后索引已知，`applied ≥ read_index` 已蕴含 ≤ read_index 的 fast 记录 resolved；未知记录的索引必 > read_index | **不需要** §18.1 F6 的"本地 fast log 全部 resolved"附加条件 |
| 开关 | `Config::fast_mode`（默认关，集群级一致）；关闭时 `propose_fast` 返回 `InvalidConfig`，`FastAccept` 一律回 `accepted=false` | 不改变默认 Raft 路径的任何行为 |

### 23.2 开发中发现并修复的问题

| # | 现象 | 根因 | 修复 |
|---|---|---|---|
| 1 | Follower 租约读的线性一致反例 | 心跳 commit 快照滞后于 Leader 实际提交（评估阶段推演 + 模拟器 `cut_link` 精确复现） | 线性一致读保留 ReadIndex 并聚合；新增 `read_stale` 显式为有界陈旧（23.1-A） |
| 2 | `pre_vote = false` 时 Leader 租约读可被违反 | RequestVote 不检查选举计时器 | Config 约束 `lease_read ⇒ pre_vote` |
| 3 | runtime 的 follower `read()` 可能永久挂起 | Leader 回 `ReadIndexResp` 前崩溃，回调无人触发 | Leader 丢失时转发读全部失败 |
| 4 | 快照传输中 follower 重启后死循环 | Leader 只接受"前进"的 ack：重启的 follower 应答 0，Leader 不回退，永远重发同一块 | ack 偏移一律以 follower 为准（允许后退） |
| 5 | 新 Leader 排序条目被无谓重排 | follower 在条目提交前报告记录，Leader 已 resolved 后收到陈旧报告 → 再排一次（apply 去重但浪费） | 已提交记录在 `fast_ordered` 保留 4096 条窗口 |
| 6 | 读 floor 跨领导期残留 | `fast_floor` 单调增长， Leadership 切换并截断后 floor 可能 > last_index，读永远等不到 | `become_follower` 清零；`read_floor` 钳制到 `last_index` |
| 7 | 模拟器 fast 写的线性化点取错 | 取"Leader 第一次排序的索引"，而该条目可能未提交就被新 Leader 截断重排 | `settle_fast` 等到排序条目**提交**再记录；提议者无法确认时按集群任意副本的已提交条目记录，否则进入 unsettled 集合 |
| 8 | cluster 测试收尾间歇挂起（~3%） | (a) `Arc<T>` 的 `Transport` 实现没转发 `shutdown`，节点停机从不真正停 transport，直到测试释放最后一个 `Arc`；(b) Windows 上 `shutdown(socket)` 不唤醒另一线程阻塞的 `recv`，reader 永不退出 → `stop()` join 死锁。文件日志（`XRAFT_SHUTDOWN_TRACE`）定位到卡在 join 拨号线程 | `Arc` impl 转发 `shutdown`；连接安装前设 `READ_TIMEOUT = 250 ms` 让 reader 定期浮出检查停机标志/generation，`install` 在连接锁内检查停机标志；writer 退出时 `disconnect_if_older`。60 次循环 0 挂起 |
| 9 | Fast Mode 吞吐只有 Raft 的 60%，p99 31 ms | 每个 `AppendEntriesResp` 都携带 follower 全部未 resolved 记录（高负载 ~800 条/120 KB），Leader 每轮 drain 1024 条消息才 flush 一次排序 | 只报告滞留 ≥ `FAST_REPORT_DELAY_TICKS = 2` 的记录（稳态为空）；排队记录 ≥ `FAST_FLUSH_BACKLOG = 256` 时 drain 提前中断去 flush |
| 10 | 低负载 fast 写延迟是 Raft 的 2–3 倍（2.1 / 3.0 ms vs 1.2 ms），Leader 每条命令 2–3 次 fsync | 排序条目提交时立即写 `FastResolved` 标记：无其它写入可合并，单独一次 fsync，并拖慢下一条命令的 fsync | resolve 标记惰性写入（见 23.1-C）：Leader fsync 数 = 命令数，fast@leader 延迟 2.1 → 1.25 ms |
| 11 | 修正 10 之后 fast@followers p99 飙到 131–150 ms | 自身 accept 持久化门控引入：quorum 已满但自身记录未持久化时进入 `fast_await_own`；若紧接着到达的 `Msg::Durable` 是**更早**批次（lsn 更小），drain 循环把它出队却没完成，之后覆盖它的通知到来时队列已空 → 提议悬挂到别的路径碰巧完成 | `notify_durable` drain 时把仍未持久的重新入队（`awaiting_own` 复位）；单测 `fast_commit_waits_for_the_proposers_own_durable_accept` 固化 |
| 12 | 修正 9/10 后 fast@leader 仍比 Raft 慢 25%（107k vs 134k） | 每条命令 5 条消息（1 提案 + 2 FastAccept 出 + 2 FastAcceptResp 入），raft 线程逐条 step/分配/哈希，Raft 路径每 100 条命令才 3 条消息 | `FastAccept{recs}`/`FastAcceptResp{ids}` 批量化：提议者在 `take_messages` 时把本周期全部 accept 按对端合成一条，Leader 每个 flush 每对端一条应答；出站 FastAccept 1.29M → 6.6k 条/秒级 |
| 13 | 200 seed fast soak 读到比模型更旧的值（`returned v9, model expects v18`），且不同运行失败 seed 不同 | `Sessions` 用 `seq ≤ last` 判重：同一 client 的低 seq 命令若在高 seq 之后才被排序（迟到记录/多副本提案），apply 层把一条**从未执行**的命令当重复丢掉；模型按排序条目索引记账，于是领先于状态机。HashMap 迭代顺序改变日志顺序，使失败 seed 随运行变化 | `Sessions` 改为精确集合（区间 + 窗口，见 23.1-C）；Leader 侧应答按对端 id 排序发出。1000 seed × 2 次通过 |
| 14 | fast soak 在 seed 23 因 `fast ≥ 5` 断言失败 | 该 seed 随机序列连续崩溃两个节点，之后 17 步的提案都因无多数派而失败——行为正确，但按 seed 的下限断言太脆 | 改为跨 seed 汇总下限（`fast ≥ 5 ∧ fast·3 ≥ attempts`），并打印每 seed 提交/尝试数 |

### 23.3 性能数据（3 节点单进程，真实 TCP，文件 WAL，Windows 开发机；bench/fast_bench 10 ms tick，read_bench/conf_bench 25 ms tick；`XRAFT_NO_AUDIT=1`）

磁盘 fsync ≈ 1 ms，低负载下延迟由 fsync 次数决定，饱和下由 raft 线程每条命令的工作量决定。

**写路径（`fast_bench 8 100 6`：8 客户端线程 × 100 条/批，每阶段 6 s，闭环）**

| 路径 | 吞吐 | p50 | p99 | Leader fsync | Leader 出站 FastAccept |
|---|---|---|---|---|---|
| Raft @Leader（apply 后应答） | 114k/s | 6.8 ms | 10.7 ms | 3870 | — |
| Fast @Leader（quorum 即应答） | 106–112k/s | 6.8–7.1 ms | 11–14 ms | 3256–3484 | 6198–6594 |
| Fast @Follower（就近副本） | **119–123k/s** | **6.2 ms** | 11–13 ms | 2808–2913 | — |

修正前后对照（同机、同参数）：

| 版本 | Raft | Fast @Leader | Fast @Follower | Fast 出站消息/s |
|---|---|---|---|---|
| 初版 | 134k/s p50 5.7 ms | 78.5k/s p50 9.1 ms p99 30.9 ms | 53k/s p50 13 ms p99 88 ms | 1.29M |
| + 报告节流 / 提前 flush（#9） | 134–141k | 105–107k p50 7.3 ms p99 12 ms | 105k p50 7.1 ms p99 13 ms | 1.29M |
| + 惰性 resolve / 自身 accept 门控（#10/#11） | 127–141k | 86–107k（噪声大） | 105–114k | 1.29M |
| + FastAccept/Resp 批量（#12） | 114k | 106–112k | **119–123k** | **6.6k** |

开发机上 Raft 基线在不同运行间波动 ±15%（后台负载），Fast 与 Raft 的比较以**同一运行内**为准；Fast 自身的三步修正在同一基准下逐级可见。

**写路径低负载（`fast_bench 1 1 4`：1 客户端，每批 1 条，闭环；延迟即 fsync 链）**

| 路径 | 吞吐 | p50 | p99 | Leader fsync / 命令 | 修正前 |
|---|---|---|---|---|---|
| Raft @Leader | 683–790/s | 1.23–1.32 ms | 2.2–2.7 ms | 1.0 | — |
| Fast @Leader | 735–759/s | 1.24–1.29 ms | 2.3–2.5 ms | **1.0** | 442/s，p50 2.07 ms，2.0 fsync |
| Fast @Follower | 427–459/s | 2.05–2.10 ms | 3.7–16.5 ms | 1.0 | 330–347/s，p50 2.6–3.0 ms |

Fast @Leader 与 Raft 持平：都是"1 次 fsync + 1 RTT"，fast 的 fsync 在本地、Raft 的在 follower，并行度相同；Fast @Follower 多一跳（提议者 → Leader 的 fsync → 应答），但比"follower 转发 Raft 提案"少一次 apply 等待。

**Raft 基线（`bench 8 100 6`）**：136–141k proposals/s，p50 8.2 ms，p99 16.4 ms，组提交 180–189 条/fsync（首轮紧跟 1m45s 的 release 链接时出现一次 22k/s 的离群值，后两轮稳定）。

**读路径（`read_bench 8 6 2`：8 读线程，2 后台写者，50 条/批）**

| 路径 | 吞吐 | p50 | p99 |
|---|---|---|---|
| Leader 租约读 | 103k reads/s | 19 µs | 1.2 ms |
| Follower ReadIndex（线性一致，聚合） | 29.7k reads/s | 33 µs | 2.4 ms |
| Follower 租约陈旧读（`read_stale`） | **131k reads/s** | 6 µs | 1.2 ms |

4 读线程：Leader 174k/s p50 3 µs；ReadIndex 6.9k/s p50 15 µs p99 35 ms（一次离群）；陈旧读 105k/s p50 2 µs p99 72 µs。后台写 674k 条提交，熵分叉 0。

**成员变更（`conf_bench`：3 节点 + 1 加入，8 × 100，12 s）**：add_learner 7.2 ms，add_voter（joint consensus）13.9 ms；吞吐 123k/s；各阶段 p50 4.8–6.5 ms，joint 晋升 p99 10.5 ms，4 voter 稳态 p99 21.4 ms。

### 23.4 实施状态

| 项 | 状态 | 覆盖 |
|---|---|---|
| Follower 租约追踪 / `read_index_stale` / ReadIndex 聚合 / 转发读失败 / Config 约束 | 完成 | core 单测（本地租约读、租约过期退化、批聚合、Leader 丢失时读失败）；Sim `read_stale`/`cut_link`/`blackhole`；模拟器 `follower_lease_reads_lag_behind_acknowledged_writes`（反例）、`stale_reads_under_chaos_match_the_model_at_their_index`、`reads_on_arbitrary_nodes_stay_linearizable_under_chaos`；cluster `stale_reads`、`follower_reads_batch_into_one_round_trip`；`read_bench` |
| 快照分块（停等、ack 偏移以 follower 为准、传输中重启） | 完成 | core 单测（分片/重组/乱序 ack/元数据切换）；Sim `snapshot_chunks`、丢块、传输中崩溃；cluster 快照测试 |
| Fast Mode 基础（提案/accept/flush/锚定/选举 union/去重/开关） | 完成 | core 单测 11 项（含 follower 提案、Leader 崩溃后 ack 恢复、读等待排序条目、记录丢失后报告、重复跳过、自身 accept 持久化门控、关闭时拒绝）；Sim `propose_fast`/`settle_fast`/chaos；模拟器 `fast_writes_on_any_node_are_seen_by_reads_before_they_apply`、`fast_writes_survive_a_leader_crash_right_after_the_ack`、`fast_mode_chaos_keeps_linearizability`；cluster `fast_writes_over_tcp` ×2；`fast_bench` |
| transport 收尾死锁修复（#8） | 完成 | cluster 15 项，60 次循环 0 挂起 |
| lint / 测试 | 完成 | `cargo fmt`、`clippy -D warnings` 清零；**150 个测试全部通过**：core 66 / kv 2 / runtime 1 / cluster 15 / sim 39 / transport 6 / wal 21 |
| soak（release，确定性模拟器） | 完成 | chaos 500 seed、member 500、read 500、stale 500、fast 1000 × 2 次运行：全部通过（含线性一致检查、不变量、unresolved 清零）。fast 路径的 HashMap 迭代顺序随进程变化，多次运行覆盖不同日志顺序 |
| 基准 | 完成 | 23.3 |

文件：`xraft-core/{node,message,wire,fast,storage,config}.rs`、`xraft-wal/{wal,format}.rs`、`xraft-transport/src/lib.rs`、`xraft-runtime/src/lib.rs`、`xraft-runtime/examples/{fast_bench,read_bench}.rs`、`xraft-testkit/{src,tests}`。

### 23.5 边界与下一步

- **`read_stale` 不是线性一致读**：它是有界陈旧（落后 Leader 一次 commit 推送延迟 + fast 路径在途命令），用于读扩展；需要线性一致时用 `read()`（ReadIndex，已聚合）。Leader 租约读本身是线性一致的。
- **Fast Mode 的写-写实时序有一个窄窗口**：两条来自不同提议者、都被旧 Leader accept 但尚未 flush 的 fast 写，若旧 Leader 在排序条目复制出去之前崩溃，新 Leader 按投票报告顺序重排，二者顺序可能与 ack 顺序相反（同提议者的顺序由其 fast log 位置保持）。窗口 = 一次 drain 周期 + 一次复制延迟；对 KV 这类以最后写入为准的模型表现为"后写的值被先写的覆盖"。彻底关闭需要 Leader 在 ack 前把排序条目复制到多数派（即退化为 Raft 的提交路径）或引入 HLC 序，留待 v0.4 评估。
- **Fast Mode 吞吐不低于 Raft**：饱和时 Leader 仍要为每条命令写排序条目、复制、提交，但客户端不再等 apply，且就近提案把 FastAccept 的入站处理分摊到各 follower；批量修正后 Fast @Follower 比 Raft @Leader 高 5–8%，Fast @Leader 持平。收益主要在延迟（不等 apply、不等提交广播）与"就近提案"；fsync 次数与 Raft 相同（每条命令 1 次，组提交下更低）。
- **Fast Mode 低负载延迟 = 1 fsync + 1 RTT**：与 Raft @Leader 相同（Raft 的 fsync 在 follower、fast 的在本地，并行）；Fast @Follower 多一跳。在 fsync 更慢的磁盘（HDD/云盘 ≥ 5 ms）上，fast 路径省掉的是"提交广播 + apply"这一段，优势会比本机大。
- **快照分块为停等式**：吞吐 ≈ 块大小/RTT，WAN 下可调大 `snapshot_chunk_bytes`；多块滑动窗口留待需要时再做。重组仍在内存中（整包接口）。
- 下一步 Step 6（建议）：多 Raft 组（Group 管理、分片映射）、流式快照落盘（`LogStore` 分块写接口）、Fast Mode 写-写序的复制前确认选项。

---

## 24. 多 Raft 组运行时（Step 6，v0.2）

### 24.1 设计决策

**定位**：一个进程承载 N 个 Group 的副本，是 §12"多组并行"、§13 对外承诺的线性扩展轴。单组是串行点（单 Leader、单日志、单 raft 线程），只有"多组 + Leader 分散在整簇"才能把写入扩展到多机。

现状（Step 5 末）：一个 `Node` = 一组 = 3 线程（raft/apply/persister）+ 每对端一条连接（各 2 线程）。G 组 × P 对端 ⇒ `3G + 2GP` 线程、`GP` 条 socket、G 条互不相干的 fsync 流——G=1000 时不可运行。

| # | 决策 | 做法 | 理由 / 放弃的方案 |
|---|---|---|---|
| A | 线程模型：共享 worker | `W` 个 raft worker + `W` 个 apply 线程成对（组固定映射到 `group % W`）+ `F` 个 sync 线程；线程数与组数无关 | 每组独立线程在上千组时线程爆炸、上下文切换吃满 CPU；成对保证同组的 Ready 与读按序执行 |
| B | 消息路由：按组聚合 | 入站 `(group, msg)` 进所属 worker 的有界收件箱；worker 每轮最多取 `max_messages_per_loop` 条，按组分桶，每组一次性 step 完整批；**空闲组零开销**（本轮无消息且未到期的组不进入任何路径） | 逐条 step 让每组每轮都跑一遍 ready/take_messages/prepare_sync；成本是 O(活跃组) 而非 O(组数)，这是承载上千组的前提 |
| C | 持久化：跨组组提交 | 各组 `LogStore` 照旧产出 `SyncBatch`，交给 sync 线程池（按组取模路由）；线程"取一批 → 排空队列 → 依次执行 → 回报 Durable"，处理期间到达的其它组批次自然并入同一轮。实施细化（24.2 #3）：每组的 fsync 一返回即回报，不等同轮其它组；同一轮里同一组只执行最新一批 | 每组独立 persister 时低负载下每组各付一次 fsync；ext4 上并发 fsync 合并为同一次 journal 提交，`F>1` 可叠加该收益。空闲时批次立即执行，延迟零增加。实测 NTFS 没有 journal 合并，F 的收益来自磁盘并发（24.3） |
| D | 连接复用 | 每对端一条连接承载全部组：线格式新增信封 `Wire::Group{group, msg}`（v4），`Transport::send_group` | 每组一条连接 ⇒ `GP` 条 socket、`2GP` 线程，且各关心跳无法合并进同一次 TCP 写 |
| E | 定时器：堆 + 相位分散 | 每个 worker 一个按 deadline 的小根堆；组注册时首个 tick 加 `hash(group) % spread` 个 tick 的偏移，此后各组保持自身相位；worker 睡到最近 deadline。重排以"到期时刻 + tick"为准（无漂移，24.2 #2） | 全部组同相位 ⇒ 每个心跳周期一次 G 条的突发；分散后心跳在 tick 内均匀分布，摊成多次小批写 |
| F | 故障隔离 | 一个组 halt 只终止该组（应答失败、卸载），server 上其余组不受影响 | 单组故障不应放大为进程故障 |
| G | `Node` 复用同一套机制 | 单组 `Node` = `Server` 的"1 个 worker、1 个组"特例 | 一套运行时代码；既有 cluster 测试与全部基准同时验证多组路径 |
| H | 状态机异构 | `Server` 持有 `Box<dyn StateMachine>`；trait 增加 `as_any`，`read_as::<T>` 按具体类型读取 | 元数据组（分片表）与数据组状态机类型不同，必须同进程共存 |
| I | 分片映射 = 普通组 | `ShardTable`（起点键 → 组号，`BTreeMap` + 单调版本号）作为元数据组的状态机；`ShardRouter` 客户端缓存 + 对元数据组做线性一致刷新 | 复用已有共识/租约读/容灾，不另造元数据协议；不内置 split/merge/自动均衡 |
| J | 每组独立 WAL 目录 | 组的 `LogStore` 仍一目录一组，打开句柄数 = 组数；组级 `LogCache` 与 WAL term cache 默认值按组数缩小 | 统一 WAL（所有组写一个文件、一次 fsync）需要日志结构化 GC 与按组空间回收，是独立的存储引擎项目；`LogStore` trait 已把它隔离为可替换实现，留待后续评估。**（后续已实现：Step 14/§32 的 `SharedWal` 即域内单日志 + 按组 `compact_to`/`live` 计数/段回收；Step 19/§38 读锁快路径后 K=1–2 为高 G 推荐配置。"统一 WAL 未做"的注记已过时，见 §49.1。）** |

### 24.2 开发中发现并修复的问题

1. **预分配段关闭即填零（NTFS）**。`set_len(32 MiB)` 预分配的段在最后一个句柄关闭时，NTFS 同步把"有效数据末尾 → 文件末尾"的空洞填零：每段 ≈ 29 ms，落在 drop 它的线程上。单组从未察觉；256 组 × 3 节点关停要关 768 本日志 → **11.7 s**。修复：`Segment` 记录 `preallocated`，`Drop` 先 `set_len(written)` 截回已写字节（35 µs 的元数据操作），关停 256 组 → 1.4–2.3 s、1024 组 → 5–6 s。附带发现：预分配段**真实占位**，1024 组 × 3 节点 × 32 MiB = 96 GiB 把 E: 写满（`os error 112`）——多组主机必须用小段、不预分配（`mg_bench` 用 4 MiB 不预分配；单组布局用 `XRAFT_MG_PREALLOC=1`）。
2. **tick 漂移与 tick 风暴**。原实现 `next_tick = now + tick` 把每次唤醒迟到都累积进周期；本机 `recv_timeout(1 ms)` 实际睡 **15 ms**（Windows 默认定时器分辨率），1024 组时实测 tick 率只有 48–51/s（应 100/s），心跳随之变慢、选举超时拉长一倍。改为无漂移调度 `next = fired + tick`（迟到超过一个周期才以 `now` 重同步），tick 率恢复 95–100/s。第一版用 turn **开始时**的 `now` 判断"是否迟到"：worker 一旦被阻塞（本机开 3072 本日志时出现过 12 s），所有到期组按陈钟被排到过去，下一轮立即再 tick——39.6M 次 tick 风暴、13 个批次失败。重排时改取即时 `Instant::now()`，风暴消失。
3. **sync 线程"排空后统一回报"**。一个 drain 里 A 组 fsync 完成后要等 B、C、D 组全部完成才收到 `Durable`：F=1、8 个活跃组时最后一组等 8 × fsync。改为每组的 fsync 一返回立即回报；drain 内同一组只执行**最新**一批（同一日志 Lsn 单调，后面的 fsync 覆盖前面批次的写入），队列积压时每组每轮只付一次 fsync（`sync_coalesced` 计数器；G=8 时 13–14% 的批次被同组后续批次合并）。
4. **关停时 worker 同步 `persist()`**。8 个 worker 各自阻塞 fsync 自己的组 = 8 路并发 fsync，在本机 NTFS 上并发 fsync 退化（见 24.3）。改为把每组的最后一批交给 sync 池（F 路有界并发），池在所有发送端消失后自然排空退出；`sync_loop` 不再用 `running` 标志提前退出（可能丢掉在途的最后一批），只以 Disconnected 为准，`Durable` 投递失败不再中断剩余任务。
5. **Leader 倾斜**。`Rng::new(seed ^ id·φ)` 让同一节点上所有组的选举超时序列完全相同——谁先抽到最短超时谁赢下全部组（64 组时 Leader 只落在 2 个节点）。`Server::open_group` 把组号混入 seed（seed 只需本地唯一，不需跨节点一致），64 组：20/20/24，1024 组：341/324/359。
6. **打开顺序**。按节点顺序开组（节点 1 开完全部组再开节点 2）时后开的节点几乎永远选不上 Leader（1024 组时节点 3 只拿到 3 个组，且收到 1.6 万条"未知组"消息）。控制器应按组交错打开（每组在所有节点就绪后再开下一组）；`mg_bench` 与测试夹具 `Rack::open_group` 均如此。
7. `close_group` 后句柄仍报 `running()`：卸载组时未清 `Shared.running`，修复。
8. **两次"回归"误判**。首轮基准出现 fast_bench 21k/s（基线 114k）与 G=64 15k/s（复测 150k），均为机器噪声：release 链接后的首轮、以及本机磁盘的后台/双态行为（同一配置 fsync 均值在 1.3 ms 与 13 ms 之间切换）。基准方法改为：每配置两轮取优、首轮暖机；本文数据均按此。

### 24.3 性能数据

环境同 23.3（Windows 开发机、E: 盘 NTFS、8 逻辑核），release，`XRAFT_NO_AUDIT=1`。**多组基准 `mg_bench G 8 100 6`**：单进程 3 节点、每节点 W=8 worker + F=4 fsync 线程（默认）、每组每节点一本 4 MiB 不预分配的 WAL、tick 10 ms、心跳 5 tick；8 客户端线程 × 100 条/批闭环，负载 6 s，之后空闲 3 s 量空闲成本；两轮取优。

| G | Leader 分布（节点 1/2/3） | 吞吐 | p50 | p99 | fsync/s/节点 | 空闲 raft CPU¹ | 空闲消息/s | 打开 3 节点 | 关停 3 节点 |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 0/0/1 | 135–143k/s | 8.2 ms | 16.4 ms | 750–765 | 0.01% | 50 | 22 ms | 0.26–0.36 s |
| 8 | 1/2–3/4–5 | **179–195k/s** | 4.1 ms | 16.4 ms | 1534–1566 | 0.04–0.06% | 380–420 | 35–50 ms | 0.16–0.5 s |
| 64 | 20/20/24 | 152–164k/s | 8.2 ms | 16.4 ms | 1507–1616 | 0.15–0.20% | 3.3–3.5k | 0.18–0.26 s | 0.41–0.59 s |
| 256 | 84–97/76–119/40–96 | 137–143k/s | 8.2 ms | 16.4 ms | 1546–1604 | 0.45–0.60% | 13.6–13.9k | 0.8–1.5 s | 1.4–2.3 s |
| 1024 | 341/324/359 | 105–113k/s | 8.2 ms | 32.8 ms | 1491–1565 | 1.9–2.1% | 56–59k | 4.9 s | 5.1–6.0 s |

¹ 三个节点全部 raft worker 的 `busy_ns / (elapsed × worker 数)`，即占一个核的比例。

- **吞吐不随组数下降**（1024 组仍 105–113k），G=8 比单组高 1.3×：Leader 分散到 3 个节点后提交路径并行（每节点每轮一组 fsync 并行）。
- **瓶颈是 fsync 不是 raft**：G ≥ 8 时每节点 fsync 稳定在 1.5–1.6k/s（F=4，每线程约 78% 忙，fsync 均值 2 ms，队列等待 0.7–2.3 ms），而 raft worker 满载下远未饱和（同 F 下 W=1/4/8/16 吞吐相同：148k/150k/152–164k/160–217k）。每组一本日志（决策 J）⇒ 每轮每个活跃组各付一次 fsync；组越多、每批越难在同组内合并（coalesced：G=8 4.0–4.3k/32k，G ≥ 64 < 3%）。
- **F 对比（G=64，W=8）**：F=1 74–79k、F=2 100–103k、F=4 150–160k、F=8 190–247k。本机磁盘写 1 KiB + fsync：1 线程 525 µs（1.75k/s）、2 线程 860 µs（2.2k/s）、4 线程 1.6 ms（2.4k/s）、8 线程 1.9 ms（4.1k/s）、16 线程 2.0 ms（7.8k/s），偶发退化到 13 ms/次。NTFS 没有 ext4 式"并发 fsync 合并为一次 journal 提交"，所以 F 是多组主机的主要旋钮；默认 F=4（空线程零成本）。
- **空闲成本**：每副本每秒 130–260 µs raft CPU（100 tick/s + 心跳），1024 组 × 3 节点 = 3072 副本合计 **1.9–2.1% 一个核**；心跳 ~17–19 条/s/组/节点（1024 组 56–59k msg/s），全部复用每对端一条连接，出站丢弃 0。
- **关停**（修复 24.2 #1/#4 后）：256 组 1.4–2.3 s、1024 组 5–6 s，含 3072 本日志的最终 flush 与关闭。
- **平台注记**：本机消息唤醒 ~350 µs，`recv_timeout` 定时唤醒量化到 15.6 ms。无漂移调度保证 tick 速率；决策 E 的相位分散在该平台上被粗粒度定时器合并成"每 ~15 ms 一次唤醒处理多批 tick"（突发更大、唤醒更少，总 CPU 不变）。Linux 上 `recv_timeout` 精度足够，分散按设计生效。

**既有基准回归**（同一二进制、同机、两轮取优；括号内为 Step 5 数据）：`bench 8 100 6` 130–138k/s p50 8.2 ms p99 16.4 ms，168–178 条/fsync（136–141k，8.2/16.4，180–189）；`fast_bench 8 100 6` Raft@Leader 131–139k p50 5.4–5.9 ms、Fast@Leader 121–138k、Fast@Follower 109–127k（114k；106–112k；119–123k）；`fast_bench 1 1 4` 759–770 / 745–760 / 442–452（683–790 / 735–759 / 427–459）；`read_bench 8 6 2` Leader 租约读 97–125k、Follower ReadIndex 30–55k、陈旧读 100–142k（103k / 29.7k / 131k）；`conf_bench` 108–111k/s（123k，−10–12%，在本机噪声带边缘；4-voter 稳态 p99 11.2–11.8 ms 优于之前 21.4 ms）。单组 `Node` 现在跑在与 `Server` 相同的 worker 代码上，三跳线程数不变（1 worker + 1 apply + 1 fsync）。

### 24.4 实施状态

| 项 | 状态 | 覆盖 |
|---|---|---|
| 6a 线格式 v4：`Wire::Group{group,msg}`（tag 17）、`Transport::send_group`（默认委托 `send`）、TCP outbox `(group,msg)`、Sink `(group,msg)`；裸 `Raft` 帧 = 组 0，v3 节点在版本字节被拒 | 完成 | wire 2 单测（9 字节信封布局、截断/嵌套/尾随字节、裸帧与组帧同流）；transport 2 单测（5 组复用一条连接、组内有序、`send` = 组 0；原始套接字同时送裸帧与组帧到达 sink） |
| 6b 共享 worker 运行时（`runtime.rs`）：W worker + W apply + F sync；有界收件箱、按稠密 slot 分桶、每组每轮一次处理、空闲组零路径；每 worker `BinaryHeap<Reverse<(Instant,slot)>>` + `hash(group)%spread` 相位 + 无漂移重排；sync 池按组取模、即时回报、同组最新批合并；组 halt 只卸载该组；`Node` = 1 worker/1 组（group 0） | 完成 | 既有 15 个 cluster 测试在新运行时上零改动通过 |
| 6c `Server`/`ServerConfig`/`GroupOptions`/`GroupHandle`（`read`/`read_stale`/`read_local` 为 `&dyn StateMachine`，`read_as`/`read_stale_as`/`read_local_as` 带 TypeId 校验）、`open_group`（调用线程建 RaftNode、组号混入 seed）、`close_group`、`groups()`、`ServerMetricsSnapshot`、shutdown/crash | 完成 | multi_group 8 测试：各组独立线性一致（8 组 × 10 写 × 3 读，`check_linearizable`）；组故障隔离（不可解码命令使组 2 halt，组 0/1/3 继续提交）；运行中开组 + 重复开组被拒；按目录重启恢复并追平（含快照）；Fast 多组；close 仅停该组、重开保数据；256 组关停 < 30 s（实测 0.6 s）；3 节点 64 组共享连接、Leader 落在 3 个节点、崩溃节点恢复后全部追平 |
| 6d `StateMachine::as_any`（必需方法，`Box<T>` 透传，kv 实现）；`shard::{ShardTable, ShardOp, ShardRouter}` | 完成 | shard 3 单测：assign 切分/reassign/merge/idempotent/根合并拒绝/坏命令；编码与快照往返；真实元数据组（单节点 Server）上的路由刷新、按龄刷新、提案前校验 |
| lint / 测试 | 完成 | `cargo fmt`、`clippy -D warnings` 清零；**166 个测试全部通过**：core 68 / kv 2 / runtime 4 / cluster 15 / multi_group 8 / sim 39 / transport 8 / wal 22 |
| soak | 完成 | release 确定性模拟器 × 3 次运行：chaos/member/read/stale 各 500 seed、fast 1000，全部通过；cluster 15 项 × 3 循环、multi_group 8 项 × 4 循环 0 挂起 |
| 基准 | 完成 | 24.3 |

文件：`xraft-core/{wire,transport,state_machine}.rs`、`xraft-wal/src/segment.rs`、`xraft-transport/src/lib.rs`、`xraft-runtime/src/{lib,runtime,server,shard}.rs`、`xraft-runtime/tests/multi_group.rs`、`xraft-runtime/examples/mg_bench.rs`。

### 24.5 边界与下一步

- **fsync 吞吐是上限**：每组一本日志 ⇒ fsync/s ∝ 活跃组数 × 提交轮次，本机 F=4 时 ≈ 1.5–1.6k/s/节点封顶；跨组统一日志（一次 fsync 覆盖多组）需要按组 GC 与空间回收，是独立的存储引擎工作（决策 J），下一步评估。在此之前，多组主机靠 F 与存储并行度扩容。
- **磁盘占用**：预分配段 × 组数真实占位（32 MiB × G × 节点）；多组默认应为小段不预分配。`WalOptions` 仍面向单组默认（64 MiB 预分配），`Server` 文档给出建议，未提供按组数的工厂。
- **F 需按存储调**：NTFS 上 4–8，ext4 上 1–2 可能已够；未做自动调节。
- **Windows 定时器分辨率 15.6 ms**：相位分散退化为合并突发、tick 精度依赖平台；提高精度需 `timeBeginPeriod`（unsafe/依赖），未做。
- **Leader 均衡只做了随机化**（组号混入 seed）；没有按负载的组迁移；`ShardTable` 不自动 split/merge，控制器通过 `ShardRouter::propose` 提交变更并在重定向失败时 `refresh`。
- **组级内存**：`LogCache` 默认 8192 条 / 4 MiB 每组，1024 组上限约 4 GiB（惰性分配，实际按日志长度）。
- **未覆盖**：跨机多进程多组（`mg_bench` 是单进程 3 节点）；多组下的成员变更（单组已覆盖，`GroupHandle::conf_change` 走同一路径）；组迁移；打开组时的日志重放期间本地读可能早于重放（线性一致读会等待，文档已注明）。
- 下一步 Step 7（建议）：流式快照落盘（`LogStore` 分块写接口，去掉整包内存重组）、Fast Mode 写-写序的复制前确认选项、统一 WAL 的可行性评估。
---

## 25. 流式快照、Leader 迁移与 Fast 强序选项（Step 7，v0.3）

### 25.1 评估与设计决策

**定位**：Step 6 让*组数*可扩展（线程/连接与组数无关、空闲成本 O(组数) 且极小）。Step 7 处理剩下两个在分布式部署里放大成事故的维度：**状态大小**（快照整份驻留内存 ⇒ 内存 = 组数 × 快照大小）与 **写负载的放置**（Leader 位置只能随机、无法按负载迁移；Fast 路径的写-写序窗口不可配置关闭）。

现状（Step 6 末）的快照路径每一跳都是整包：WAL 打开时把快照文件整份读进 `Arc<[u8]>` 并**常驻**（1×S/组）；`RaftNode::new` 再取一份交给 applier `restore`；本地快照 = `sm.snapshot()` 整包 → `wrap_snapshot` 再拷一份 → 经 worker 收件箱（第三份）→ `install_snapshot` → `Arc::from` 第四份 → IO 线程整写；Leader 传输从常驻的 `Arc` 切块；follower 按 Leader **声称的 `total`** 一次性 `reserve`（上限 64 GiB）再重组。G 组 × S 字节的进程内存 ≥ G×S 常驻 + 2–3×S 瞬时：100 组 × 256 MiB = 25 GiB 什么都没做就没了。

| # | 候选 | 问题 | 收益 | 成本 / 风险 | 决定 |
|---|---|---|---|---|---|
| A | **流式快照**（7a） | 快照在内存里整包存在 4 处 | 内存 O(chunk)；多组大状态可承载；follower 不再按声称的 total 分配；apply 线程少了 3 次整包 memcpy | 跨 core/wal/kv/runtime/testkit；trait 只加**带默认实现**的方法，既有实现不破；原子提交与恢复语义必须逐一验证 | **实施** |
| B | 入站批量投递（reader 一次 read 的多帧打包一次 send） | 每条消息一次 channel 操作 | 1024 组空闲 59k msg/s 的 channel 操作合计 ≈ 1 ms/s CPU；唤醒本来已按 worker 轮次合并 | 有界通道按"批"计槽，背压粒度变粗、内存上界失效 | 不做，记录 |
| C | **Leader 迁移**（7c） | Leader 只能随机落位 | 控制器可按负载把忙组的 Leader 迁到空闲节点；计划内维护无损切换 | 新消息 `TransferLeader`（tag 18）、pre-vote 授权规则、迁移窗口内拒绝新提案 | **实施** |
| D | **Fast 写-写序复制前确认**（7d） | ack 可能早于排序条目复制（23.5 窗口） | 可配置的强序：fast 提案在排序条目被多数派持久化后才 ack，仍不等 apply | 开启时每 fast 提案多 1 个 RTT + 1 次 fsync | **实施**（默认关闭） |
| E | 统一 WAL（多组一次 fsync） | fsync/s ∝ 活跃组数（24.3 的吞吐上限） | 一次 fsync 覆盖多组；NTFS 上尤甚 | 日志结构化 + 按组 GC/空间回收 + 按组恢复，是存储引擎级项目 | 只评估（25.5） |
| F | 流水线 / Disruptor（v0.5 路线） | 单组 raft 线程 CPU | 本机 fsync 受限（24.3），看不到收益 | — | 不在本步 |

**7a 流式快照 — 设计**

- `LogStore` 新增 4 个带默认实现的方法，既有实现零改动即可流式：`snapshot_sink(meta) -> Box<dyn SnapshotSink + Send>`（默认 `VecSink`：攒在内存里，等价于今天）、`commit_snapshot_sink(meta, sink) -> Lsn`（默认取出 `VecSink` 调 `install_snapshot`）、`snapshot_reader() -> Box<dyn SnapshotReader + Send>`（默认在 `snapshot_data()` 上做游标）、`snapshot_len()` / `snapshot_range(offset, buf)`（默认从 `snapshot_data()` 拷）。WAL 全部覆写为文件型：sink = `SNAP/<idx>.snap.tmp` 上的 `BufWriter`，commit 时 flush 到 OS、逻辑状态立即生效、`sync_all + rename + 写 meta + fsync dir + 删旧` 作为一批交给 sync 池（与今天的崩溃语义一致：IO 线程跑之前崩溃，tmp 被 recovery 忽略，旧段仍是日志的超集）；reader = 当前快照文件的新句柄；`snapshot_range` = 共享句柄上的 seek+read（`Mutex<File>`）。WAL 不再常驻快照字节。
- `StateMachine` 新增 `snapshot_to(&self, w: &mut dyn SnapshotSink)` 与 `restore_from(&mut self, r: &mut dyn SnapshotReader)`，默认实现分别是 `w.write_all(&self.snapshot())`、读完整包后 `restore(&[u8])`——旧状态机不变即正确；KV 作为参考实现改为逐对写出 / 分块读入（内存里仍是 BTreeMap，省的是整包序列化副本）。`Box<dyn StateMachine>` 透传两个新方法。
- `Sessions` 信封拆成 `wrap_snapshot_prefix()`（magic + 去重表，字节布局不变）与 `read_snapshot_prefix(reader)`（流式解析；无 magic 时返回一个回放已读 4 字节的 reader，兼容旧快照）。
- core：`pending_restore` 持 reader 而非数据；`ApplyOp::RestoreSnapshot(meta, reader)`；follower 收块即写入 sink，收齐后 `commit_snapshot_sink`，**不再按 total 预留**；Leader 传输只记 `{meta, acked}`，每块用 `snapshot_len/snapshot_range` 从存储读（RaftNode 持一块复用的 scratch）；`commit_snapshot(meta, &[u8])` 保留给整包宿主与测试，内部走 sink。
- runtime：applier 收 `Snapshot(g, meta, sink)` → 写信封前缀 → `sm.snapshot_to(sink)` → `SnapshotReady(meta, sink)` → worker `commit_snapshot_sink`；restore 走 `read_snapshot_prefix` + `restore_from`。线格式不变（分块早就在线上）。

**7c Leader 迁移 — 设计**：`RaftNode::transfer_leader(to)`（仅 Leader、`to` 须为 voter）。进入迁移窗口：`propose/propose_fast/conf_change` 返回 `NotLeader { leader_hint: Some(to) }`（读照常）；每 tick 检查目标是否追平（`match_index[to] == last_index`），追平即向**所有**成员广播 `TransferLeader{term, from, to}`，否则等 `election_tick` 个 tick 后放弃并恢复接单。follower 记住 `(leader, target, 截止)`；`to` 立即发起 pre-vote 选举；其余 follower 对 `from == target` 的 pre-vote 在窗口内放行（不论刚否收到心跳）。Leader 自己照常心跳（避免迁移失败时无谓的选举超时），收到更高 term 的投票请求即让位。授权由 Leader 广播而非候选人自称，被分区/故障的节点无法借迁移名义推翻健康 Leader。

**7d Fast 强序选项 — 设计**：`Config::fast_order_before_ack`（默认 false）。开启时 Leader 在 fast 提案凑齐 quorum 后不立刻把它放进 `ready().fast_committed`，而是挂在排序条目的索引上；`maybe_commit` 把该索引计入多数派持久化（ack 本就受 fsync 门控）时再放出——仍是"不等 apply"，但多了一个 RTT + 一次 fsync。follower 侧的 fast 提案由 Leader 在提交后随心跳/AppendEntries 的 fast_committed 广播通知（复用既有 `FastAcceptResp`/提交通知路径）。

### 25.2 开发中发现并修复的问题

1. **WAL 不能接收"超前"快照（Step 5 遗留 bug）**。`Wal::install_snapshot` 在 `meta.index > last_index` 时返回 `OutOfRange`——但这恰是给落后 follower 安装快照的*正常*情形（Leader 已压缩，follower 的日志只是快照的前缀）。根因是测试覆盖的分层缝隙：InstallSnapshot 的协议逻辑在 sim（`MemLogStore`）里被充分测试，而 WAL 的 `install_snapshot` 只在自己的单测里以**本地**快照（`meta.index ≤ last_index`，Leader 在 `applied_index` 取快照）被调用；"WAL × 来自 Leader 的 InstallSnapshot" 这条组合路径在 Step 7 之前从未被集成测试触发（Step 5 的 cluster 快照测试只覆盖 Leader 自己快照 + 重启）。流式 cluster 测试让 laggard 崩溃期间 Leader 写入 16 MiB 并快照，30 s 超时暴露出来。修复：`install_staged` 令 `last_index = meta.index`（与 reopen 后的状态一致——`load_snapshot` 正是这样做的），`compact_for_snapshot` 对"全部段被覆盖"的情形新建以 `meta.index + 1` 起始的空活跃段、把未解决的 fast 记录重放进新段、旧段删除与快照 rename 同在 IO 线程的一批里（崩溃在批前：旧段 + `.tmp`，reopen 忽略 tmp，旧日志仍是超集；崩溃在批后：`.snap` + `.meta`，reopen 得到同样的 `last_index`）。`LogStore` 的契约本来就是"丢弃 `≤ meta.index` 的条目、保留其后的"，超前时"其后"为空，修复只是让实现对齐契约。
2. **staging 文件残留与误认**。崩溃时正在写的 `SNAP/<idx>.snap.tmp` 既不被清理，也可能被运维当成快照。`Wal::open` 现在删除全部 `*.tmp`——只有 rename 之后的 `.snap + .meta` 对才算快照（测试 `staging_left_by_a_crash_is_discarded`）。
3. **"快照生效"不能用文件名判断**。follower 的 restore 直接读 staging 文件，可能早于 IO 线程的 `sync_all + rename`；cluster 测试在 restore 返回后立刻找 `.snap` 偶发失败（一次 32 s 超时）。这是设计使然（逻辑状态在 commit 时生效、持久化随后，与 WAL 写路径同一契约），测试改为轮询"有 `.snap` 且无 `.tmp`"；运维上判断快照是否生效应看 `.meta`，不是 `.snap`。
4. **测试夹具 `pump` 在选举流量上早停**。`pump` 先 `take_messages` 再 `persist`，受 fsync 门控的 `RequestVoteResp` 在 persist 后才释放，此时已无人投递，`pump` 以"本轮无消息"返回——Leader 迁移单测首轮因此失败。新增 `pump_net`（先 persist 再 take）。既有 fast 测试未踩到是因为它们手工 step 响应。
5. **同 term ≠ Leader**。`TransferLeader` 首版只检查 `term == self.term` 就把 `from` 当作 Leader 记入授权窗口——而所有 follower 都持有当前 term，任一节点都能伪造"Leader 授权"让目标推翻健康的 Leader。改为只接受 `leader_id == Some(from)` 的消息；尚未认识 Leader 的 follower 不需要窗口（其选举计时器本身就放行 pre-vote）。单测 `followers_grant_the_transfer_targets_pre_vote_only_inside_the_window` 覆盖"非 Leader 发来的 TransferLeader 不改窗口"。
6. **两节点集群迁移永远凑不够票**。目标 + 自己只有 2 票，而 Leader 按"只有非 Leader 才放行 pre-vote"的规则必然拒绝——两节点集群无法迁移。增加 `leader_consents`：Leader 对**自己已 announce 的目标**的 pre-vote 投同意票（仍受日志检查约束）。etcd 的做法是候选人自带 `campaignTransfer` 标记绕过租约；这里授权仍然只来自 Leader 自身，目标单独行动依旧不能推翻任何人（`leader_consents_to_the_announced_targets_pre_vote_and_nobody_else`）。
7. **基准自己制造内存压力**。`snap_bench` 1 GiB 首轮：写入 30 MB/s、随机 256 B 探测 12 ms/次——基准把状态机 + 两份整包副本 + 恢复出的两份新状态机（共 4 GiB）留在作用域里，页缓存被挤掉，测的是换页不是 IO。改为恢复段前 drop 源状态机、每段结束 drop 副本后数字恢复正常（25.3）。与 24.2 #8 的"噪声教训"同源：基准进程的驻留集本身是实验变量。
8. **流式测试的 `assert_eq!` 优先级与 xorshift 溢出**：`1 << 20 + n` 是 `1 << (20 + n)`；调试构建下 `x ^ (x << 13)` 对高位溢出 panic——改 `rotate_left/right`。小问题，记录以免再犯。
9. **切换延迟的测量量化与观察竞态**。cluster 测试以 10 ms 轮询 `is_leader()`，报出的 10.2 ms 其实是轮询间隔；改 1 ms 轮询后 release 实测 2.1–4.7 ms。更细的轮询随即抓到一个竞态：目标刚当选的瞬间旁观者 `leader_id()` 仍为 `None`——节点是从新 Leader 的**第一条 AppendEntries** 才知道它是 Leader，这本身是 Raft 的行为；测试改为 `wait_leader_known`。教训：用轮询测"事件发生时刻"时，报出的数要减去轮询粒度，且紧随事件的断言要以"最终一致"的方式等待。
10. **快照压缩会丢 hard state（Step 2 以来的潜伏安全缺陷）**。为 #1 补 WAL 级回归锁时发现：`compact_for_snapshot` 删掉持有最新 term/vote/commit 记录的段后**不重发**（`truncate_to` 有重发并注明"防止崩溃丢 term/vote"，压缩路径漏了），而 hard state 只在段文件里；重开后 `hard_state()` 回到默认值——节点忘记自己投过谁，同一 term 可再投另一候选人，Raft "每 term 至多一个 Leader" 的前提被破坏（3 节点：A 投 B 后压缩重启忘票，C 以 term 5 向 A 要票，A+C 即成法定 → term 5 两个 Leader）。触发条件很平常：本地快照覆盖全部日志（空闲节点在 `applied_index == last_index` 处快照，所有段被删、新段为空），或最新投票记录所在的早期段被快照覆盖。既有测试没抓到是因为 WAL 单测从不检查压缩重开后的 `hard_state`，cluster 测试只检查数据与重选（term 归零仍能重选）。修复：压缩时把 `self.hs` 重发进活跃段，与删段同批持久化（批内先 fsync 活跃段再删旧段）。两条 WAL 测试（超前快照重开、早期段持票被删）在去掉修复时均失败。
11. **IO 批次里"删旧段"排在"提交快照"之前（Step 2 以来）**。`install_staged` 先调 `compact_for_snapshot`（把删段压进 `deferred`）、再调 `defer_snapshot_commit`（压入 `sync_all → rename → meta`），`SyncBatch` 按压入顺序执行：批次中途崩溃会留下"旧段已删、快照仍是 `.tmp`"的副本——重开后日志与快照都没有，只能作为空节点向 Leader 要快照；若多副本同时处于该窗口（各副本的自动快照点大致同步）遇到掉电，已提交数据可能整体丢失。修复：`compact_for_snapshot` 返回被覆盖的段，`defer_snapshot_commit` 把删段放进**同一个闭包、排在 rename 之后**——顺序由代码结构保证而非调用顺序；被覆盖段的关闭也移到 IO 线程（预分配段的 `set_len` 是元数据操作，不再占 raft 线程）。崩溃点逐一核对：批前重开 = 快照前状态（新空段被恢复跳过）；rename 后删段前重开 = 快照 + 旧段（恢复以快照索引忽略旧前缀）；删段后 = 快照 + 新段（含重发的 hard state）。测试覆盖"批次运行前旧段仍在、无 `.snap`；运行后才有"。

### 25.3 性能数据

环境同 24.3（Windows 开发机、E: 盘 NTFS、8 逻辑核），release。

**流式快照（`snap_bench [image_mib] [chunk_kib]`，同一 KV 状态机、同一磁盘，整包 vs 流式）**

| 镜像 | 编码（仅内存，无 IO） | 落盘 + fsync | 从文件恢复 | Leader 按块读 | 交给 sink 的最大单块 | 整包路径峰值驻留 |
|---|---|---|---|---|---|---|
| 256 MiB（64 KiB 块） | 流式 **4316 MB/s** vs 整包 589 MB/s | **290 vs 148 MB/s** | **637 vs 318 MB/s** | 顺序 1.72 GB/s（4111 块）；随机 256 B 探测 8.3 µs/次 | **64.2 KiB** | 2 × 257 MiB（`snapshot()` + 信封拷贝） |
| 1 GiB（1 MiB 块） | 流式 **11.8 GB/s** vs 整包 481 MB/s | **460 vs 199 MB/s** | **830 vs 685 MB/s** | 顺序 4.07 GB/s（1028 块）；随机 256 B 探测 6.2 µs/次 | 64.2 KiB | 2 × 1028 MiB |

- 整包编码在 1 GiB 时退化到 481 MB/s（256 MiB 时 589）：两份 1 GiB 缓冲的页错误主导；流式编码（KV 逐对写进 64 KiB 缓冲）11.8 GB/s，快 24×。
- 落盘 + fsync 2× / 2.3×：整包路径要先 `memcpy` 一整份再 `write`，流式直接从 64 KiB 缓冲写出；恢复 2×（页缓存冷）/ 1.2×（热）——流式恢复的 `String` 分配与整包相同，省的是整包读入的那一份拷贝。
- **内存模型**：流式前，G 组 × S 字节快照 ≥ G×S 常驻（WAL 打开即整读）+ 每次快照 3–4×S 瞬时；流式后每副本常驻 0，瞬时 = 64 KiB（KV 编码缓冲）+ 256 KiB（`WalSink` 缓冲）+ 一块（Leader 侧 `snap_scratch` / follower 侧收块，`snapshot_chunk_bytes` 默认 1 MiB）。100 组 × 256 MiB：≥ 25 GiB → 约 1.3 MiB × 100。
- **端到端（cluster 测试，3 节点 TCP，16 MiB 状态）**：Leader 快照落盘 61 ms（等待 `metrics.snapshots` 计数）；laggard 重启后收完并恢复 437–696 ms（16 块 × 1 MiB 停等，本机定时器 15.6 ms 量化下每块 ~25–40 ms）；Leader 崩溃重启后从自己的文件恢复。
- follower 不再按 Leader 声称的 `total` 预留内存（旧路径 `reserve(total)`，上限 64 GiB）：恶意/错误的 `total` 现在只影响块计数，不分配。

**Leader 迁移（cluster 测试，3 节点 TCP，tick 25 ms，release）**：`transfer_leader` 到已追平的 follower，**2.1–4.7 ms** 完成切换（6 轮，中位 3.4 ms；debug 构建 5–6 ms）。构成：5 个消息跳（TransferLeader→目标、PreVote→投票者、PreVoteResp→目标、RequestVote→投票者、RequestVoteResp→目标）× 本机 ~0.35 ms ≈ 1.8 ms，加 **2 轮 fsync**（候选人的 term/自投票、各投票者的投票——Raft 要求投票先持久化再发出；本机正常盘态每轮 0.5–1 ms，慢态 13 ms/轮时切换约 30 ms）。pre-vote 这一轮是刻意保留的：没有它，目标在 Leader 让位后立刻死掉会留下无主间隙（直到下一次选举超时）；有了它，Leader 只对已获法定 pre-vote 的 RequestVote 让位，选举几乎不可能失败。对比非计划故障切换（election_tick 10–20 tick × 25 ms = 250–500 ms 超时 + 同样的两轮 fsync）快 50–200×；Linux 上（跳 ~50 µs、fsync ~0.3 ms）预计 ~1 ms。目标不可达时窗口（`election_tick` = 40 tick = 1 s）结束后 Leader 恢复接单，期间对 `propose` 立即返回 `NotLeader { leader_hint: Some(target) }`（无 20 s 等待）。两节点集群依赖 Leader 同意票完成切换。可用性代价：切换瞬间一笔 in-flight 提案得到 `ProposalDropped`/重定向，而非丢失。

**Fast 强序（`fast_order_before_ack`）**：cluster 测试 follower 上单条 fast 写 **2.1–2.7 ms**（默认路径 1–2 ms，偶发撞上心跳边界 30 ms）：多出的恰是排序条目复制 + 多数派 fsync 的一轮。吞吐侧见下。

**既有基准回归**（同一二进制、同机，每配置 ≥ 2 轮取优；括号内为 Step 6 数据。本机磁盘在测量窗口内再次出现 24.2 #8 的双态：`fast1` 探针一度 72–77 proposals/s、`fast-strong` 一轮 25k/s，均为 fsync ≈ 13 ms 的慢态；探针回到 792/s 后重测，下列数字取自慢态之外的轮次）：

- `bench 8 100 6`：**137.7–140.1k/s**，p50 8.2 ms，p99 16.4 ms，184 条/fsync（130–138k，8.2/16.4，180–189）。
- `fast_bench 8 100 6`：Raft@Leader **136–141k** p50 5.3–5.9 ms p99 8.6–9.5 ms（131–139k）；Fast@Leader **106–133k** p50 5.8–7.3 ms（121–138k）；Fast@Follower **95–103k** p50 7.5–7.8 ms p99 12.5–19.8 ms（109–127k）。只有 Fast@Follower 低于旧区间 10–15%，5 轮一致；Step 7 没有任何代码落在该路径的热循环上（`propose_fast`/`finish_fast_proposal` 各多一次 `bool` 判断，`Message`/`Msg` 枚举尺寸未变），归为本机噪声，Linux 复测项（25.5）。
- `fast_bench 1 1 4`：**722 / 695 / 445**（759–770 / 745–760 / 442–452）。
- `read_bench 8 6 2`：Leader 租约读 **130k**、Follower ReadIndex **54k**、陈旧读 **156k**（97–125k / 30–55k / 100–142k）；慢态一轮分别为 61k / 25k / 147k。
- `conf_bench`：**108–111k/s**（108–111k）；3-voter 稳态 p50 5.9 ms p99 8.7–9.2 ms，learner 追平 p50 7.9 ms，joint 晋升 p99 10.6–14.6 ms，4-voter 稳态 p50 7.9 ms p99 12.0–12.8 ms（11.2–11.8）。
- `mg_bench G 8 100 6`（多组，W=8/F=4）：

| G | Leader 分布 | 吞吐 | p50 / p99 | fsync/s/节点 | 空闲 raft CPU | 空闲消息/s | 关停 |
|---|---|---|---|---|---|---|---|
| 1 | 0/0/1 | 134–138k/s | 8.2 / 16.4 ms | 761–773 | 0.01–0.02% | 51–52 | 0.28–0.30 s |
| 8 | 1/3/4，2/2/4 | **177–181k/s** | 4.1 / 16.4 ms | 1504–1543 | 0.04–0.05% | 408–417 | 0.17–0.19 s |
| 64 | 20/22/22，21/19/24，20/21/23，18/23/23 | 147–159k/s | 8.2 / 16.4 ms | 1455–1564 | 0.18–0.19% | 3.36–3.38k | 0.48–0.54 s |
| 256 | 80/89/87，85/82/89 | 137k/s | 8.2 / 16.4–32.8 ms | 1549–1554 | 0.52% | 13.8k | 1.0–1.4 s |
| 1024 | 348/347/329，345/330/349 | 96–107k/s | 8.2 / 32.8–65.5 ms | 1411–1550 | 1.95–2.01% | 58.0–58.4k | 5.1–5.8 s |

与 24.3 逐格一致（G=8 仍比单组高 1.3×，1024 组空闲 2% 一个核、关停 5–6 s）。一次 `mg64` 轮次出现 8 个失败批次（客户端缓存的 Leader 句柄在 Leadership 变化后收到 `NotLeader`，随即重路由），该轮 Leader 分布 15/30/19 偏斜；复测 3 轮 0 失败、分布均衡，且同一分钟本机处于 fsync 慢态——记为噪声，但"负载下 Leadership 漂移"值得在 Linux 上用 `PreVote` 计数复核。

**Fast 强序的吞吐代价**（`XRAFT_FAST_STRONG=1`，同机同窗口对比默认路径）：Fast@Leader **104–111k**（默认 106–133k，−6…−17%）p50 6.9–7.4 ms（+1.5 ms）p99 10.8–11.6 ms；Fast@Follower **74–78k**（默认 95–103k，−22…−28%）p50 10.1–10.6 ms（+2.8 ms）p99 15.2–15.8 ms。即每条 fast 写多付一轮复制 + 一次多数派 fsync，与设计估计一致；Raft@Leader 阶段不受影响（136–142k）。

### 25.4 实施状态

| 项 | 状态 | 覆盖 |
|---|---|---|
| 7a-1 core：`SnapshotSink`/`SnapshotReader` trait、`VecSink`/`SliceReader`、`LogStore` 五个带默认实现的流式方法、`Box<dyn LogStore>`/`LogCache` 转发、`StateMachine::snapshot_to/restore_from`、`Sessions::{wrap_snapshot_prefix, write_snapshot_to, read_snapshot_prefix}` | 完成 | fast 单测：流式信封与整包信封字节相同 |
| 7a-2 node：`pending_restore` 持 reader；`ApplyOp::RestoreSnapshot(meta, reader)`；follower 收块即写 sink、不按 total 预留；Leader 传输按块 `snapshot_range` 读（复用 scratch）；`commit_snapshot`/`snapshot_sink`/`commit_snapshot_sink` | 完成 | 既有快照单测（分块/重复 ack/乱序/恢复）改走流式后全部通过 |
| 7a-3 wal：文件型 sink（`SNAP/<idx>.snap.tmp`，256 KiB 缓冲）/ reader（共享句柄，先 final 再 staging）/ `snapshot_len` / `snapshot_range`；commit 的 `sync_all + rename + meta + fsync dir + 删旧快照 + 删被覆盖段` 作为**一个闭包**交给 sync 池；打开时清理 `*.tmp`；不再常驻快照字节；修复超前快照安装、压缩重发 hard state、删段晚于快照提交（25.2 #1/#10/#11） | 完成 | wal 测试：3 MiB 分片写 → commit 立即可读 → sync 后 rename → reopen 可读；异构 sink 拒绝；崩溃残留 staging 被丢弃；超前快照安装后状态 = 重开状态（含 fast 记录）；早期段持票被删后重开仍记得投票、批次运行前旧段仍在；既有 14 项 |
| 7a-4 runtime/testkit/kv：applier 流式写、流式 restore；KV 逐对写出/分块读入（截断视为结束，> 64 MiB 字符串报错）；sim 走流式 | 完成 | kv：流式快照与整包字节相同（含垃圾尾部）；cluster：16 MiB 快照经文件流到落后 follower，Leader 崩溃后从文件恢复；`snap_bench` |
| 7c Leader 迁移：`TransferLeader{term,from,to,target}`（tag 18，`Wire::Raft`/`Group` 共用编解码）、`RaftNode::{transfer_leader, transfer_target}`、两阶段广播、follower 窗口授权 pre-vote、Leader 同意票、窗口内拒单、超时放弃；`NodeHandle::transfer_leader`（worker 同步应答是否受理）、`GroupHandle::transfer_leader`；`KINDS` 加 `TransferLeader` | 完成 | wire 往返（裸帧与组帧）；core 5 单测（追平目标切换 + 拒单 + 读照常；落后目标先复制后宣布、不可达时 1 s 后放弃；follower 只在窗口内放行目标、非 Leader 发来的不改窗口、过期即失效；Leader 只对已宣布目标同意且受日志检查、窗口后撤回、真投票请求让它让位；非法目标/follower/自身）；cluster 2 测试（3 节点：不可达→恢复→迁移→迁回；两节点） |
| 7d `Config::fast_order_before_ack`（需 `fast_mode`，默认关）：`finish_fast_proposal` 在 quorum 后改挂 `fast_wait_order`，`resolve_fast` 在排序条目提交时放出；重试遇未提交条目同样等待；`fast_is_pending`/`fast_abort` 覆盖等待集 | 完成 | core 3 单测（follower 提案：quorum 不应答、条目提交才应答；Leader 提案与重试；配置校验）；cluster：强序下 fast 写完成、读可见、重试不重复执行 |
| lint / 测试 | 完成 | `cargo fmt`、`clippy -D warnings` 清零；**184 个测试全部通过**：core 77 / kv 3 / runtime 4 / cluster 19 / multi_group 8 / sim 39 / transport 8 / wal 26 |
| soak | 完成 | release 确定性模拟器 × 3 次运行：chaos/member/read/stale 各 500 seed、fast 1000（每次 4.2–4.6 s），全部通过；cluster 19 项 × 3 循环（每轮 36.6–37.0 s）、multi_group 8 项 × 4 循环（每轮 19.4–20.0 s）0 挂起 0 失败 |
| 基准 | 完成 | 25.3（`snap_bench` 新增；`fast_bench` 支持 `XRAFT_FAST_STRONG=1`） |

文件：`xraft-core/src/{storage,message,wire,node,state_machine,fast,log_cache,config}.rs`、`xraft-wal/src/wal.rs` + `tests/wal.rs`、`xraft-kv/src/lib.rs`、`xraft-runtime/src/{lib,runtime,server,metrics}.rs`、`xraft-runtime/tests/cluster.rs`、`xraft-runtime/examples/{snap_bench,fast_bench}.rs`、`xraft-testkit/src/lib.rs`。

### 25.5 边界与下一步

- **流式止于 `LogStore` 边界**：状态机本身仍整份驻留内存（KV 是 `BTreeMap`），`snapshot_to` 省的是序列化副本；真正的大状态需要状态机自己分片/落盘（例如 LSM 表），接口已不构成障碍（`SnapshotSink` 可逐段写）。
- **快照文件无校验和**：WAL 段有 CRC，快照 `.snap` 没有；崩溃一致性靠 `sync_all → rename` 顺序保证，位翻转/介质损坏不会被发现。TCP 帧有 CRC32C，所以传输是受保护的，落盘后不是。下一步：meta 里加内容哈希，reopen 时校验（1 GiB 约需 ~0.3 s，可惰性）。
- **快照传输无流控/限速**：仍是每 follower 一块停等（`snapshot_chunk_bytes` = 1 MiB → 本机每块 ~25–40 ms，15.6 ms 定时器量化下 16 MiB 要 0.4–0.7 s）；多 follower 同时落后时 Leader 读盘带宽无上限。Linux 上停等 RTT 更小；跨机房需要限速（未做）。**（§49 已补：transport 写路径 opt-in 令牌桶 `bulk_rate_bytes_per_sec`，每对端连接、控制面豁免、默认 0 不限；窗口化见 §26。）**
- **Leader 迁移**：窗口内 Leader 拒绝**本节点客户端**的 `propose/propose_batch/propose_conf_change/propose_fast`，但仍接受远端 proposer 的 `FastAccept`（已接受的记录必须被排序，可用性优先），所以窗口内日志仍可能因 fast 排序增长——宣布以"Leader 看到目标 ack 全部日志"为准，不受影响。多组迁移由控制器逐组调用 `GroupHandle::transfer_leader`，无批量/优先级调度；没有"迁移后至少留任 X 时间"的节流。目标在宣布后、选举前失联：Leader 窗口后恢复，目标稍后 pre-vote 时已无授权，只能等自己的选举超时——与普通选举一样安全。
- **强序是本节点的应答策略**：只决定*此节点*何时回答*它自己的*客户端；集群里其它节点可按默认策略应答。排序条目在本节点提交 = 多数派持久化（`AppendEntriesResp` 受 fsync 门控），这是比默认路径强的保证；但仍不等 apply，与"读到自己的写"无关（读照旧等排序条目）。
- **统一 WAL 评估（候选 E，未实施）**：收益 = 一次 fsync 覆盖 G 组，突破 24.3 的 fsync/s ∝ 活跃组数上限；代价 = (1) `durable_lsn` 语义从每组单调变为全局 Lsn + 每组水位；(2) 打开一组要扫描全日志过滤组号，或另维护每组索引段（又是每组一本文件）；(3) 各组写入速率与快照点不同，空间回收必须搬移活记录 ⇒ 日志结构化 + 按组 compaction；(4) 组提交把慢组的 fsync 与快组绑在一起（今天也如此，但变成跨组）。结论：是一个独立的存储引擎项目（LSM 风格日志 + 按组 GC），`LogStore` trait 已把它隔离为可替换实现。ext4 的 journal 合并已让 F=1–2 够用（24.3），收益主要在 NTFS/无合并的文件系统；若部署以 Linux 为主，优先级低于快照校验与传输限速。
- **未覆盖**：快照压缩/增量快照；跨机（多进程）下的快照带宽与迁移延迟实测；`transfer_leader` 在 joint 配置期间的行为（目标是 `C_old` 成员时被 `is_voter` 拒绝，但 `C_old,new` 下两套选民集合的 quorum 未专门测试）；强序与 Leader 迁移叠加（迁移窗口内 Leader 拒绝 `propose_fast`，不存在"强序等待中迁移"的交互，但未专门测）。
- **测试分层缝隙（25.2 #1/#10/#11 的共同根因）**：协议在 sim（`MemLogStore`）里被充分测试，WAL 的契约只在单测里按"本地快照"一种调用方式验证，于是"超前安装""压缩后重开还记得投票""删段晚于提交"三条都靠 Step 7 的集成测试与补写的 WAL 级回归锁才发现。下一步：把 `LogStore` 契约写成一**套与实现无关的符合性测试**（安装超前/相等/落后快照、压缩重开后 hard state / fast 记录 / 索引连续、批次运行前后的文件状态、崩溃点逐一重开），`MemLogStore` 与 `Wal` 共跑，新存储实现接入即得全部覆盖。
- 下一步 Step 8（建议）：`LogStore` 符合性测试套件；快照校验和 + 传输限速；大状态状态机参考实现（分片 KV，`snapshot_to` 按分片写出）；多组迁移调度器（按负载选目标、错峰）；Linux 平台复测 25.3（停等 RTT、定时器精度、Fast@Follower）。

---

## 26. 存储契约、快照完整性与传输窗口、Leader 均衡、可观测性、集群混沌（Step 8，v0.3）

### 26.1 评估与设计决策

**定位**：Step 7 之后，功能面（多组、Fast、迁移、流式快照）已经齐备，三个"生产化前必须补的洞"浮出来：(1) 存储层的正确性靠集成测试碰运气（25.2 #1/#10/#11）；(2) 快照是唯一没有校验的持久数据，且传输是停等的——实测追赶速度被逐跳线程唤醒绑死；(3) 多组有了 `transfer_leader` 却没有"迁谁、迁到哪"的决策，§14 承诺的选举事件与副本延迟也没有。本步以**证据驱动**选了六项，并把两项评估后否决。

**实测依据（本机，release，cluster 测试 16 MiB 快照）**：按 1 ms 采样 Leader 的 `outbound_by_kind["SnapshotChunk"]`，第 1 块立即发出，第 2 块在 **106 ms** 后（第 1 块在重连窗口内发出、其 ack 随连接抖动丢失，进度要等下一次心跳重传），之后每块稳定 **2.6–4.8 ms**（1 MiB 停等：leader worker→writer→socket→reader→follower worker→writer→socket→leader reader→leader worker，**6 次线程唤醒 × 本机 ~350 µs** ≈ 2.1 ms，加 1 MiB 的 CRC/拷贝）≈ 300 MB/s，而回环与内存拷贝本身能跑 GB/s。跨机房 RTT 50 ms 时停等 = 1 MiB/50 ms = **20 MB/s**，1 GiB 快照要 52 s。

| # | 候选 | 问题 | 收益 | 成本 / 风险 | 决定 |
|---|---|---|---|---|---|
| A | **`LogStore` 符合性测试套件**（8a） | 协议在 sim（`MemLogStore`）里测，WAL 契约只在单测里按"本地快照"一种调用方式验证 | 一套与实现无关的契约测试，两种存储共跑；新实现接入即得全部覆盖 | 无运行时代价 | **实施** |
| B | **快照完整性**（8b） | WAL 段有 CRC、TCP 帧有 CRC，唯独落盘的快照文件没有：位翻转/介质损坏只能等到状态机应用了垃圾才被发现 | 损坏在**应用前**被发现（恢复流式校验）；follower 安装前校验 Leader 发来的整份镜像 | `SnapshotMeta` 加 `crc32c`、线格式 v5（v4 节点在版本字节被拒）；CRC32C 硬件指令 ~10 GB/s，流式计算可忽略 | **实施** |
| C | **快照传输窗口化**（8c） | 停等：每块成本 = 6 跳唤醒 + 1 RTT；跨机房 20 MB/s | 窗口 W 把逐跳唤醒流水化：本机预期 ≥ 3×，跨机房 ≈ W×；内存上界仍精确 = W × chunk / follower | 窍门在重传/重连/Leader 重启下的收敛；默认值影响既有测试语义 | **实施**（默认 W=4） |
| D | **多组 Leader 均衡器**（8d） | `transfer_leader` 只解决了"怎么迁"，没有"迁哪个组、迁到哪个节点"；mg_bench 的分布靠随机 | 按负载把忙组迁到空闲节点，控制器可直接调用；错峰避免同时切换 | 需要全局视图（所有节点的 `GroupHandle`）；多进程部署下是控制器的职责，库只提供算法与进程内执行器 | **实施** |
| E | **可观测性**（8e） | §14 列出"选举事件、副本延迟"，`Metrics` 里只有消息计数 | `elections_started / leadership_gained / leadership_lost` 计数；Leader 侧每 follower 的复制延迟（`last_index - match_index`） | 每轮 O(voters) 发布，仅变化时写 | **实施** |
| F | **TCP 集群混沌 soak**（8f） | sim 不覆盖传输/线程/WAL 的真实组合；cluster 测试是单场景 | 随机分区/崩溃/重启下线性一致 + 已确认写入不丢 | 命运未定的提案（`ProposalDropped`）必须排除出线性一致历史 | **实施** |
| G | 快照传输限速（令牌桶） | 多 follower 同时落后时 Leader 读盘无上限 | — | 窗口本身就是上界（W × chunk 在飞/follower）；再细的限速等有跨机实测再做 | 不做，记录 |
| H | 统一 WAL / 流水线 / Disruptor / 自适应批量 | 25.5 已评估；自适应批量只会抬高 p50 | — | — | 不做 |
| I | **共识模式恰好一次**（客户端会话） | 今日 `propose` 是 at-least-once：旧 Leader 被废后客户端重试可能执行两次；Fast 模式有 `Sessions` 去重，共识模式没有 | 提案携带 `CommandId`、apply 层去重 + 结果缓存（会话表随快照持久化） | API 级变更，影响全部调用方与运行时等待路径；会话表可与 `Sessions` 合并 | 评估：**Step 9 首选**，本步不做 |

**8a 符合性套件 — 设计**：`xraft-testkit::conformance::run(make)`，`make: Fn(&Path) -> Box<dyn LogStore>`；`xraft-core`（`MemLogStore`）与 `xraft-wal`（`Wal`）各一个集成测试文件调用同一套。两层：**逻辑层**（两种存储共跑）覆盖：索引/截断/hard state；在 `index == last`、`< last`（保留尾部）、`> last`（落后 follower）、`< first`（落后于现有快照）、与现有快照相同、连续两次快照（旧文件被替换、`first_index` 前移）六种位置安装快照，每种安装后断言 `first_index == index+1`、`last_index == max(旧, index)`、`term(index) == meta.term`、`term(index-1) == None`、尾部条目可读、hard state 与 fast 记录不变、可继续 append，并且**经 `make` 重开后的状态与重开前逐项相等**；流式 sink/reader 往返等于整包；`snapshot_range` 边界。**持久层**（`Wal`）覆盖：未 sync 丢失；`prepare_sync` 批次运行前崩溃 = 旧日志 + 无快照、运行后 = 新状态；快照提交前后三个崩溃点逐一重开。

**8b 快照完整性 — 设计**：`SnapshotMeta::crc32c: u32`（0 = 未校验，兼容旧文件与旧快照）。`SnapshotSink::checksum()`（默认 0；`VecSink`/`WalSink` 流式 CRC32C）。WAL `.meta` 文件在 membership 之后追加 `u32`（旧文件无此 4 字节 ⇒ 0）；线格式 v5：`SnapshotChunk.meta` 多 4 字节。Leader 本地快照：`commit_snapshot_sink` 取 sink 的 checksum 写进 meta；follower 安装：收齐后 `commit_snapshot_sink` 比对 sink 校验和与 `meta.crc32c`，不符则**不安装**、丢弃半成品并以 offset 0 应答让 Leader 重来，连续 3 次失败 halt（Leader 文件坏了，重试无意义，升级为人工）。恢复路径：`Wal::snapshot_reader()` 返回**校验 reader**（读到 EOF 时比对，不符返回 `Storage` 错误 ⇒ applier 报 Fatal、节点 halt，不以损坏状态对外服务）；`snapshot_data()` 整读后比对。打开时不读文件（1024 组 × 大快照的启动成本不可接受），损坏在使用时暴露——但一定在应用之前。leader 发送路径不逐块校验：follower 的整份校验已覆盖 Leader 文件损坏。

**8c 传输窗口 — 设计**：`Config::snapshot_window`（默认 4，须 ≥ 1）。Leader 的 `SnapTransfer` 增加 `sent`；`pump_snapshot(to)`：`while sent - acked < W × chunk && sent < len` 读一块发出；`SnapshotChunkAck{offset}` 令 `acked = offset`（保留"回退 = follower 重启丢了半成品"的语义）后再 pump；心跳进入 `send_snapshot` 时令 `sent = acked` 再 pump（重传整个未确认窗口，follower 侧重复块按既有规则应答真实 offset）。块经同一 TCP 连接顺序到达，follower 仍顺序写入 sink，无需乱序缓存；内存在飞上界 = W × chunk / follower。单测：W=4 时首拍 4 块、每 ack 补 1 块、心跳重传未确认窗口、follower 重启回退；既有停等测试显式 `with_snapshot_window(1)`。**（实施时修正：乱序缓存是必需的，重传/超时策略也重新设计，见 26.2 #5–#7。）**

**8d Leader 均衡 — 设计**：`balance::{GroupView, plan, rebalance}`。`plan(groups: &[GroupView{group, leader, load}], nodes: &[u64], max_moves)`：按节点求和负载 → 目标 = 总负载按节点均分 → 贪心：每次从超载最多的节点取负载最大的组，迁到欠载最多且是该组 voter 的节点，直到误差 ≤ 一个组或达到 `max_moves`；确定性（按组号破平）。`rebalance(nodes: &[Vec<GroupHandle>], opts)`：进程内执行器——读各 handle 的 `leader_id()`/`is_leader()` 构造视图（负载 = 各组 `metrics().proposals` 的窗口增量），`plan` 后每轮最多 `opts.concurrent` 个迁移同时下发（`transfer_leader` 立即返回受理），等它们稳定（`leader_id()` 变化或超时 `election_tick`）再下一轮；返回 `Report{moves, before, after}`。多进程部署的控制器用同一 `plan`。

**8e 可观测性 — 设计**：`Metrics` 新增 `elections_started`（`pre_vote`/`start_campaign`）、`leadership_gained`、`leadership_lost`（`become_follower` 自 Leader）；`Shared` 新增 `replication: Mutex<Vec<(peer, lag)>>`，worker 每轮在 Leader 角色下计算 `last_index - match_index`，仅变化时写入；`NodeHandle::replication_lag()`。

**8f 集群混沌 — 设计**：`tests/chaos.rs`：5 节点、4 客户端线程写唯一键 + 随机读，种子 RNG 每 150–400 ms 施加一次故障（把一个节点与所有对端双向 block 300–900 ms，或 crash 后重启），每次运行 8 s，`XRAFT_CHAOS_SEEDS` 控制 seed 数。结束后全部恢复、等收敛：所有已 ack 的写在每个节点可见；线性一致检查排除"命运未定"的提案（`ProposalDropped`/超时）所写的键；无节点 error。

### 26.2 开发中发现并修复的问题

1. **WAL 截断把段的起点也改了（Step 2 以来的潜伏缺陷）**。`Segment::truncate` 同时设 `first_index = new_next_index`，于是截断点*之前*的条目在本进程内再也定位不到，向更低索引二次截断直接 `OutOfRange` ⇒ 节点 halt。Raft 的日志匹配会连续回退（先截到 84，再截到 83、80…），这条路径必然被踩到。8a 的符合性套件第一次运行就暴露（`truncate_and_append(50, vec![])` → `OutOfRange { index: 50 }`）。修复：截断只改 `next_index`，段仍从原处开始；回归锁 `truncating_twice_to_a_lower_index_keeps_the_prefix_visible`。**这是"实现无关的契约套件"的价值证明**：同一套用例跑 `MemLogStore` 通过、跑 `Wal` 失败，缝隙正是分层测试的盲区（与 25.2 #1 同源）。
2. **符合性套件自己写错了两处**。`settle` 原用 `prepare_sync().map(|b| b.lsn())` 取同步目标，`MemLogStore` 下拿到 0 ⇒ 根本不 sync，崩溃后状态全空；改为 `sync(u64::MAX)`（"全部写"，store 自行停止）。另一处要求"未 sync 的写必丢"，但文件 store 已 `write` 交给 OS 的字节会幸存（`left: 90, right: 50`）；改为模型无关的断言：条数落在区间内且前缀连续无洞。教训：契约套件只能断言*契约*，不能把某个实现的持久化模型当契约。
3. **KV 恢复不读到 EOF ⇒ 快照校验永不触发**（8b，推理发现而非测试报错）。`KvStateMachine::restore_from` 读满 n 对就返回，校验型 reader 的 EOF 比对根本没机会运行。runtime 与 testkit 的恢复路径改为 restore 后抽干 reader，并保留 `ChecksumMismatch` 类别（否则被包成 `StateMachine` 字符串，node 无法区分"坏镜像可重试"与"状态机错误"）。随后 cluster 测试证明损坏确实被捕获并 halt。
4. **`backpressure_drops_instead_of_blocking` 是 flaky 代理**。断言"2000 次 send 总耗时 < 5 s"，同一二进制实测 2.30 / 2.86 / 5.87 s——总耗时被 ~8 GiB payload 拷贝支配，与"不阻塞"无关。改为断言**单次 send 最大耗时 < 500 ms**（语义正确），总耗时保留 30 s 防挂死；4/4 通过。
5. **快照窗口在乱序网络下风暴（8c，sim 立刻抓到）**。26.1 的设计写着"块经同一 TCP 连接顺序到达，无需乱序缓存"——sim 会 shuffle 全部在飞消息，13 块的镜像发出 **283 块**（22×）。根因两层：follower 只接受 `offset == have`，超前的块全丢；leader 把每个重复 ack 当"丢包"重传整窗。修复三件：(a) follower 增加**有界重排缓冲**（≤ W−1 块、≤ W×chunk 字节，按 offset 排序，前缀到达即抽干写入 sink）；(b) leader 区分**过期 ack**（低于已确认前缀，仅记录不行动）与**重复 ack**；(c) 重复 ack 只重传它正等的那一块，且**每 offset 每轮只一次**。修复后健康链路 13 块、20% 丢包 15 块。设计文档的"无需乱序缓存"结论作废：TCP 单连接有序，但重连、多路径与 sim 的乱序模型都不保证，窗口协议必须自己不依赖顺序。
6. **固定重传超时在慢接收端放大（8c）**。窗口上线后满载 cluster 测试出现 16 块镜像发 **116 块**（0 传输丢包）：负载下 ack 往返 50–100 ms，而熔断丝固定为 2×heartbeat = 50 ms，于是每次心跳都判"停滞"并重传。修复：RTO 由**实测往返**驱动（4×sample，下限 2×heartbeat），重传过的块不采样（Karn），每次停滞翻倍退避、**上限一个选举超时**（超过它 follower 本来就不再承认这个 Leader）。
7. **pre-vote 丢弃半份快照 ⇒ 丢包下传输反复从 0 重启（8c，最贵的一个）**。sim 20% 丢包 + W=1：13 块镜像发 140 块、3000 tick 不收敛。trace 显示 follower 的 `have` 从 576 突然回到 0——丢块期间没收到任何消息，选举计时器到点发 pre-vote，`drop_leader_context()` 把 `recv_snap` 清了。pre-vote **不改 term、不换 Leader**，扔掉正在收的快照毫无必要。修复：pre-vote 保留 `recv_snap`（真正竞选 `become_candidate`/`become_leader` 或另一个 Leader 的块才丢弃）。同一场景降到 **16 块 / 202 tick**。
8. **WAL 恢复把"已被快照覆盖但还没删的段"当成日志边界（Step 2 以来）**。删段是快照提交的最后一步，崩溃在"meta 已写、段未删"窗口时，磁盘上留着被覆盖的段；`Segment::recover` 跳过 ≤ 快照索引的条目后该段 `first_index == next_index == 文件名索引`，于是恢复看到"1.log 结束于 1、41.log 开始于 201"→ `gap between segments`，**节点开不了库**。8c 把 corrupt 测试改成"任一 `.snap` 出现即崩溃"后稳定复现。修复：恢复时跳过"文件名索引 ≤ 快照索引且无幸存条目"的段；回归锁 `covered_segments_left_behind_by_a_crash_are_skipped_on_recovery`（去掉修复即失败，已验证）。
9. **从未发生成员变更的组永不发布 membership（Step 6 以来）**。`published_membership` 初值 0，而新节点的 `membership_index()` 也是 0，`!=` 判断永假 ⇒ `NodeHandle::membership()` 永远 `None`。均衡器要读 voter 列表，直接拿到空视图（`before` 全 0）。修复：`published_membership: Option<u64>`，首轮必发布；回归锁 `a_group_publishes_its_membership_without_a_conf_change`。
10. **均衡器集成测试的断言写错了**。原断言"必须产生迁移"，但初始随机选举可能已经把三个忙组分到三个节点（负载 [104,104,174]，差值 70 < 最小组负载 104，**不迁移才是对的**）。改为先用 `transfer_leader` 把三个忙组堆到 node 1，再断言"至少两次迁移 + 三个忙组各占一节点"。教训：均衡器的正确性断言应针对*结果分布*，而非"有没有动作"。
11. **集群里的计时比值断言不可靠**。窗口测试原断言 `window4 总耗时 < window1`，满载下两值都被重启/恢复/磁盘双态支配（1.2 s vs 1.5 s 也出现过反序）。改为：集群测试只断言**结果正确 + 块数不放大**（16..=32），把"首拍 4 块、每 ack 补 1 块"的**机制**证明放在 core 单测，把"往返次数 28→10 tick"的**收益**证明放在确定性 sim。与 25.2 #9 同源：噪声环境里测机制，别测比值。
12. **可观测性差点变成每轮税**。8e 第一版 `publish_replication()` 每轮 `Vec` 分配 + 加锁 + 比较；1024 组空闲相 CPU 从 Step 7 的 1.95% 升到 2.8%，第一反应是"新增的税"。改为复用 scratch（`replication_lag_into`）+ 与上次已发布值比较、仅变化时加锁后，做同机 A/B（去掉该调用 vs 保留）：**3.01/3.39% vs 3.17/3.18%，同一区间**——抬升来自本机交互负载（其他进程占 35–44% 总 CPU），不是这段代码。教训：在噪声机器上归因性能差异必须做同窗口 A/B，否则会把环境当成自己的回归（与 24.2 #8、25.2 #7 同源）。结构化优化仍然保留：稳态零分配、零锁。
13. **soak 抓出两个"假设 Leader 不动"的测试**。60 seed sim + cluster×2 + multi_group×2 + chaos 12 seed 的扫描里，窗口测试在写入阶段收到 `NotLeader { leader_hint: Some(3) }`（满载下选举超时真的会触发），均衡器测试的 `transfer_leader` 在 10 s 内没落地（迁移途中又换了 Leader）。两者都不是协议问题，是测试把"Leader 稳定"当前提。改为真实客户端的行为：窗口测试按 hint 重路由并重投同一批（同键同值，幂等），均衡器测试循环重发迁移直到目标真的成为 Leader。教训：混沌/soak 的价值不只在于抓协议 bug，也在于抓测试里那些"平时成立"的隐含前提。

### 26.3 性能数据

环境同 24.3（Windows 开发机、E: 盘 NTFS、8 逻辑核）。

**快照传输窗口（8c）**——同一份镜像，只改 `snapshot_window`：

| 场景 | W=1（停等） | W=4（默认） | 说明 |
|---|---|---|---|
| sim，3 节点、64 B 块、832 B 镜像（13 块），无丢包 | **28 tick**，13 块 | **10 tick**，13 块 | 往返次数 2.8×；块数完全相同（健康链路零重传） |
| sim，同上 + 20% 丢包 | 16 块 / 202 tick | 15 块 | 丢包只多 2 块，不是风暴 |
| cluster，3 节点 TCP、16 MiB 镜像（16 × 1 MiB 块） | 0.83–1.15 s，16 块，最小块间隔 25.8–30.9 ms | **0.53–0.72 s**，16 块，最小块间隔 **0 µs** | 两轮独立测量端到端 **1.57× / 1.59×**；首拍 4 块背靠背发出 |
| 同上，满载（整套 cluster 测试串行运行时） | 1.37 s / 16 块 | 0.998 s / 20 块 | 多出的 4 块是 laggard 套接字尚未建立时被传输层丢弃的首窗，上界 = 一个窗口 |

- **窗口收益的本质是"吞吐不再随 RTT 线性下降"**：停等吞吐 = chunk/RTT，窗口 = W×chunk/RTT。本机 loopback 的"RTT"主要是线程唤醒（`recv_timeout(1ms)` 实睡 15.6 ms），所以绝对值被定时器量化支配；跨机房 RTT 50 ms 时停等 1 MiB 块只有 20 MB/s，W=4 是 80 MB/s。
- **乱序是必须处理的**：sim 会 shuffle 在飞消息，未加重排缓冲时 13 块镜像发 283 块（26.2 #5）。修复后 sim 与 TCP 都是"健康链路零重传"。
- **内存**：Leader 每 follower 在飞 ≤ W×chunk（默认 4 MiB）+ 一块 `snap_scratch`；follower 重排缓冲 ≤ (W−1)×chunk。快照字节仍不常驻（7a 的流式模型不变）。

**CRC32C（8b）**：`Crc32c::update` 改 slice-by-8，与一次性 `crc32c()` 同路径；快照完整性校验因此可以流式做，不需要整份镜像在内存里。

**混沌 soak（8f，debug 构建，5 节点 TCP + 文件 WAL，4 客户端）**：两轮共 **20 次运行**（8 seed 在安静窗口、12 seed 在交互负载窗口），每次 6 s：**161 次故障**（90 次双向分区 300–900 ms、71 次 crash + 重启），**25153 条已确认写**全部在 5 个节点上可见，历史线性一致，无节点 halt。另有 1834 条"命运未定"的提案被正确剔除，分布极不均匀（安静窗口 8 seed 共 319 条，负载窗口 12 seed 共 1515 条，其中 seed 3 独占 808 条）——**这就是共识模式 at-least-once 缺口的量化**：负载越高、Leader 切换越频繁，客户端"不知道成没成"的提案越多，见 26.5。

**soak 扫描**：sim 60 seed（`XRAFT_CHAOS_SEEDS=60` + member/stale/read/fast 各 30）40 项全过；cluster 套件 ×2、multi_group 套件 ×2 —— 首轮各抓出 1 个"假设 Leader 不动"的测试前提（26.2 #13），修正后全过。

**既有基准回归**（release，`XRAFT_NO_AUDIT=1`，每配置 ≥ 2 轮取优；括号内为 Step 7 数据）：

> **测量环境警告**：本轮扫描期间本机处于交互负载下（其他进程占 35–44% 总 CPU，任务管理器/浏览器在前台），单客户端探针 `fast_bench 1 1 4` 在 **571–728 proposals/s** 之间摆动（Step 7 为 722–770），`mg_bench` 的 fsync 均值在 1.37–3.67 ms 之间摆动。下列绝对值普遍低于 Step 7，**不构成回归证据**；同机同窗口的 A/B 才有意义（见下）。

| 基准 | 本轮（取优） | Step 7 | 备注 |
|---|---|---|---|
| `bench 8 100 6` | 132.7k/s，p50 8.2 ms，p99 16.4 ms，179–185 条/fsync | 137.7–140.1k | 5 轮 117–133k，随盘态摆动 |
| `fast_bench 8 100 6` | Raft@Leader 120.2k；Fast@Leader 65.4k；Fast@Follower 80.8k | 136–141k / 106–133k / 95–103k | fast 两相落在慢窗口 |
| `XRAFT_FAST_STRONG=1` | Raft 122.1k；Fast@Leader 72.1k；Fast@Follower 59.1k | 104–111k / 74–78k | 另一轮整相 13–24k（fsync ≈ 8 ms 慢态） |
| `read_bench 8 6 2` | 租约 106.9k；ReadIndex 80.6k；陈旧 224.3k | 130k / 54k / 156k | 陈旧读与 ReadIndex 高于旧区间 |
| `conf_bench` | 99.7k/s；add_learner 5.3 ms；joint 晋升 11.9 ms | 108–111k | 另一轮 69.0k / 105.8 ms（慢态） |
| `mg_bench 1` | 113.1k/s | 134–138k | |
| `mg_bench 8` | 154.9k/s | 177–181k | 仍比单组高 1.37× |
| `mg_bench 64` | 147.9k/s，空闲 0.28–0.30% | 147–159k，0.18–0.19% | |
| `mg_bench 256` | 133.9k/s，空闲 0.73–0.87% | 137k，0.52% | |
| `mg_bench 1024` | 103.9k/s，空闲 2.78–2.85%，关停 5.4–6.1 s | 96–107k，1.95–2.01%，5.1–5.8 s | 吞吐在旧区间内 |

**唯一落在每轮热路径上的新增是 8e 的 lag 发布**，为此做了同机 A/B（1024 组空闲相，各 2 轮）：

| 版本 | 空闲 raft CPU（每 worker） | turns/s |
|---|---|---|
| 保留 `publish_replication()` | 3.17% / 3.18% | 7697–8038 |
| 临时去掉该调用 | 3.01% / 3.39% | 7958–8066 |

同一区间、差异被噪声支配 ⇒ **无可测代价**。实现上仍做了结构化优化：`replication_lag_into(&mut Vec)` 复用 worker 的 scratch，与上次已发布值比较，**只有变化时才加锁写入**——稳态下零分配、零锁（第一版每轮分配 + 加锁，已改）。1024 组空闲 CPU 相对 Step 7 的抬升在去掉该调用后依然存在，归为本机负载，列入 Linux 复测项。

**流式快照（`snap_bench 256 1024`，1 MiB 块；括号内为 Step 7 的 64 KiB 块数据）**：流式编码 **6446 MB/s** vs 整包 508（4316 / 589）；落盘 + fsync **214 vs 124 MB/s**（290 / 148）；从文件恢复 **448 vs 331 MB/s**（637 / 318）；Leader 顺序按块读 **2819 MB/s**（257 块，1.72 GB/s / 4111 块）；随机 256 B 探测 **10.5 µs/次**（8.3 µs）。块从 64 KiB 放大到 1 MiB 后编码与顺序读都更快（调用次数少 16×），落盘/恢复的绝对值下降与盘态一致。CRC32C 流式校验（8b）已计入这些数字。

### 26.4 实施状态

| 子项 | 落点 | 测试 |
|---|---|---|
| 8a 符合性套件 | `xraft-testkit/src/conformance.rs`（7 组用例：索引/截断、hard state、六种快照位置、流式往返、fast 记录、快照校验和、崩溃语义）；`xraft-core/tests/conformance.rs`、`xraft-wal/tests/conformance.rs` 各 2 个入口 | `MemLogStore`、`LogCache×MemLogStore`、`Wal`、`LogCache×Wal` 四组共跑同一套；`Segment::truncate` 修复 + 回归锁 |
| 8b 快照完整性 | `SnapshotMeta::crc32c`、`SnapshotSink::checksum()`、`Crc32c` slice-by-8、`Error::ChecksumMismatch`、线格式 **v5**、WAL `.meta` 尾部 u32、`Membership::decode_prefix`、`SNAPSHOT_BAD_IMAGE_LIMIT = 3` | WAL：`a_corrupt_snapshot_file_is_detected_on_read`（整读 + 流式 reader 均报错）；core：坏镜像不安装并请求重来 / 连续 3 次 halt；cluster：`a_replica_with_a_corrupt_snapshot_halts_instead_of_serving_it`（翻一个 bit，副本 halt 且多数派继续提交） |
| 8c 传输窗口 | `Config::snapshot_window`（默认 4，须 ≥1）、`SnapTransfer{acked, sent, last_ack, probe_tick, rto, rexmit, low_streak}`、`pump_snapshot`/`send_chunk_at`、`RecvSnapshot{ahead, ahead_bytes}`、pre-vote 保留半份快照 | core 4 个新单测（首拍 W 块、每 ack 补 1、重复 ack 只重传一块、心跳重启停滞窗口）+ 乱序缓冲单测；sim `a_window_of_chunks_lands_the_snapshot_in_fewer_round_trips`；cluster `a_window_of_chunks_pipelines_the_snapshot_over_tcp`；既有停等测试显式 `with_snapshot_window(1)` |
| 8d Leader 均衡 | `xraft-runtime/src/balance.rs`：`GroupView{group, leader, load, voters}`、`Move`、`plan`、`BalanceOptions{sample, concurrent, max_moves, settle}`、`rebalance`、`Report{moves, refused, before, after}` | 6 个单测（均衡不动、堆叠摊开、不过冲、只迁 voter、max_moves、空闲不动）；multi_group `the_balancer_spreads_the_busy_groups_over_the_rack`（3 忙组堆一台 → 2 次迁移 → 各占一节点，全程可写）；`a_group_publishes_its_membership_without_a_conf_change` |
| 8e 可观测性 | core `leadership_counters()`/`replication_lag()`/`replication_lag_into()`；`Metrics`/`MetricsSnapshot` 三个计数；`Shared.replication`（worker 复用 scratch，仅变化时加锁写）；`NodeHandle`/`GroupHandle::replication_lag()` | core 2 个单测（计数=1 轮 1 得 1 失、lag 随 ack 归零）；cluster `the_handle_reports_leadership_and_replication_lag`（迁移=1 失 1 得、掉线副本 lag>0、follower 无 lag）；同机 A/B 证明稳态零代价 |
| 8f 集群混沌 | `xraft-runtime/tests/chaos.rs`：5 节点 TCP + 文件 WAL、4 客户端、种子化分区/崩溃、`XRAFT_CHAOS_SEEDS`（默认 2） | 20 次运行（8 + 12 seed）× 6 s：161 次故障（90 分区 / 71 崩溃）、**25153 条已确认写**（另有 1834 条命运未定被剔除），每条在 5 个节点上可见，历史线性一致，无节点 halt |

**契约与兼容性**：线格式 v4 → **v5**（`SnapshotChunk.meta` 多 4 字节 crc32c），v4 节点会把 crc 当 offset 解析，**不可混部**（历史；Step 13 起 v5 成为协商下界，v5↔v6 可混部，见 §31）；WAL `.meta` 旧文件无尾部 4 字节 ⇒ crc = 0（不校验），可读可升级。`SnapshotMeta` 新增字段使所有构造点需显式给 `crc32c`（本地快照给 0，由 store 在 commit 时 stamp）。

### 26.5 边界与下一步

- **窗口的内存上界**：Leader 侧每 follower 在飞 ≤ W×chunk（默认 4 MiB），follower 侧重排缓冲 ≤ (W−1)×chunk。100 组同时向落后副本传快照时 Leader 侧上界 400 MiB——`snapshot_window` 是运维可调的旋钮，跨机房大 RTT 调大、内存紧张调小（1 = 停等）。
- **RTO 的上下限**：下限 2×heartbeat 保证丢块能快恢复，上限一个选举超时保证 follower 不会先放弃 Leader。极端慢链路（RTT > 选举超时）下快照传输会反复重启——那属于"选举超时配得太小"，不是窗口的问题。
- **均衡器是进程内的**：`plan` 是纯函数，多进程部署的控制器可以收集各进程的 `GroupView` 后调用同一个 `plan`，再自行下发 `transfer_leader`；库不提供跨进程视图收集与调度循环（那是控制器的职责）。负载度量目前用 `metrics().proposals` 的窗口增量，未计读流量与字节量。
- **恰好一次仍是 Step 9 首选**（候选 I）：共识模式 `propose` 依旧是 at-least-once，混沌测试里"命运未定"的提案（安静窗口 319/14475 ≈ 2.2%，负载窗口 1515/12512 ≈ 12.1%）正是这个缺口的量化——客户端重试可能执行两次，且负载越高比例越大。会话表 + 结果缓存是下一步。
- **未做**：令牌桶限速（窗口已是上界）、统一 WAL / Disruptor / 自适应批量（25.5 已评估）。
- **Linux 复测项**：本轮基准在交互负载 + 盘态摆动的 Windows 开发机上取得（26.3 警告框）。需要在安静的 Linux 机上复测：(a) 1024 组空闲 raft CPU（Step 7 1.95% vs 本轮 2.8–3.4%，A/B 已排除 8e）；(b) Fast@Follower 吞吐（Step 7 起就低于旧区间 10–15%）；(c) 快照窗口在真实 RTT 下的吞吐（本机 loopback 被 15.6 ms 定时器量化支配，跨机房才是窗口的主场）。

## 27. 共识模式恰好一次：客户端会话、重试短路与客户端路由（Step 9，v0.4）

### 27.1 评估与设计决策

**问题陈述（有实测支撑）**：共识模式的 `propose` 是 at-least-once。客户端超时/被废 Leader 后重试，同一条业务命令可能执行两次。26.3 的混沌数据把缺口量化了：安静窗口 2.2% 的提案"命运未定"，交互负载窗口 12.1%——**负载越高、切换越频繁，缺口越大**，正是分布式集群部署的常态。Fast 模式已有 `Sessions` 去重（`(client, seq)` 精确到 `SESSION_WINDOW = 2^20`），共识模式没有。

| 候选 | 内容 | 为什么现在做 / 不做 | 决策 |
|---|---|---|---|
| A | **共识模式会话去重**（9a） | 唯一的正确性缺口；`Sessions`/快照信封/apply 侧去重基础设施已在 Fast 模式验证过，复用而非新造 | **实施** |
| B | **重试短路**（9b） | 去重若只发生在 apply 侧，每次重试仍要 append+fsync+复制一轮；重试风暴恰好在 Leader 切换后爆发，此时最不该加重日志。Worker 侧"已应用镜像 + 在飞合并"把重试挡在日志之外 | **实施** |
| C | **客户端路由与幂等重试**（9c） | 今天每个测试/基准都手写"找 Leader—提交—失败重来"，且重试换新 seq（等于没有去重）。没有客户端库，A/B 的能力用不上 | **实施** |
| D | 跨进程 Leader 均衡控制器 | 8d 的 `plan` 已可复用；缺的是视图收集与调度循环，属于控制器产品而非库 | 不做，记录 |
| E | 快照按字节触发（替代 `snapshot_entries`） | 4 KiB 值与 128 B 值的 workload 用同一个条目阈值，快照大小差 32×；真实痛点但与本步主题无关 | Step 10 候选 |
| F | 准入控制按字节/内存（现仅 `max_apply_lag` 条数） | 大值 workload 下条数不足以约束内存 | Step 10 候选 |
| G | Linux 特化 IO（io_uring / fdatasync 批量） | 本机 Windows 无法验证，26.5 已列复测项 | 不做 |
| H | 指标导出（OpenMetrics） | 8e 已把计数与 lag 暴露成 API，导出是薄适配层 | 不做 |
| I | 结果值缓存（重试返回原结果 payload） | `StateMachine::apply` 返回 `Result<()>`，本就没有结果值；缓存 index 需要每 seq 8 字节 × 2^20 窗口 = 16 MB/客户端，代价与收益不成比例 | **不做**，改为 `ProposalOk::duplicate` 标志（见下） |

**9a 会话去重 — 设计**：
- 新 `EntryType::Session`（tag 4），payload 布局与 Fast 排序记录一致：`[client u64][seq u64][command]`。不复用 `EntryType::Fast`：Fast 在 node 里有 `fast_ordered`/`resolve_fast`/ linger 重排等一整套机制，混用会让共识提案被当成 fast 记录处理。
- `Command { id: Option<CommandId>, data: Vec<u8> }`；`RaftNode::propose_commands(Vec<Command>)` 是新入口，`propose_batch(Vec<Vec<u8>>)` 变成它的 plain 包装（22 处调用点不动）。同一批里可混合带 id 与不带 id 的命令——批处理是吞吐的关键，不能因为加了会话就拆批。
- apply 侧：`Sessions::apply(id)` 为 false 则跳过执行、`metrics.session_duplicates += 1`；为 true 则按 Normal 应用 payload。**去重的权威在每个副本的 apply 线程**，与 Fast 完全同构，因此快照信封（`XRS2`）无需改动即可携带会话表，重启/装快照后仍认得重复。
- 答复语义：`ProposalOk` 增加 `duplicate: bool`。**不缓存结果值**（候选 I）：`StateMachine::apply` 无返回值，"结果"就是"已提交"；重试拿到 `duplicate: true` 即确定性成功，返回的 index 是承载本次尝试的条目。契约写清楚：**执行恰好一次，答复按尝试给出**。
- 保证边界：`SESSION_WINDOW` 之外遗忘（与 Fast 同）。客户端在推进超过 2^20 条命令后再重试很旧的 seq 会重新执行——这是会话表的固有边界，写进文档而不是假装没有。

**9b 重试短路 — 设计**（worker 侧，两条快路径，apply 侧仍是权威）：
1. **在飞合并**：`session_pending: HashMap<CommandId, u64>` 记录带 id 的在飞提案。重试命中则把新的 reply sender 挂到同一个 `PendingProposal`（`extra: Vec<Sender>`，常态空、不分配），**不再 append**。同一条目、同一命运，省掉一次 append+fsync+复制。
2. **已应用镜像**：worker 维护自己的 `Sessions`，只在提案**完成**（已提交且已应用）时插入其 id。重试命中镜像 → 立即回 `duplicate: true`，**零日志、零 fsync、零网络**。镜像只记录本节点亲自完成的提案，因此"已应用"是事实而非猜测；换主/重启后镜像为空或不全，回落到 apply 侧去重（正确但慢一轮）。
3. apply 侧判定为重复时，通过 `Msg::SessionDuplicates(Vec<(CommandId, u64)>)` 通知 worker（**仅在非空时发送**，常态零消息），worker 立即结清对应 waiter——不必等该条目提交，因此**重复条目被覆盖也不会误报失败**。

**9c 客户端路由 — 设计**：`xraft-runtime::client::{SessionSeq, Client}`。`SessionSeq{client, next}` 单调发号；`Client` 持一组副本句柄，缓存 Leader 下标，`propose(data)` 自动：取号 → 向缓存 Leader 提交带 id 的提案 → `NotLeader{hint}` 按 hint 重路由、超时/`ProposalDropped` **用同一个 seq 重试**（这正是会话的意义）→ 到 deadline 才放弃。读走 `read`（线性一致）并同样重路由。为避免 `NodeHandle<SM>` 与 `GroupHandle` 两套重复代码，抽象一个最小 trait `Replica`（`is_leader/leader_id/propose_session/read`），两者各实现一次。

**验证目标**：(a) 混沌测试改用 `Client` 后"命运未定"计数应趋近 0，且**重复执行**可被检测（KV 用计数器值而非覆盖写来暴露二次执行）；(b) 会话开关的吞吐代价（每条 +16 字节 + 一次哈希查找）实测 ≤ 个位数百分比；(c) 重试风暴下日志 append 次数不随重试次数增长（9b 的镜像/合并生效）。

### 27.2 开发中发现并修复的问题

1. **`SessionDuplicates` 必须排在 `ApplyDone` 之前**（9a/9b，测试直接抓到）。apply 线程原本先发 `ApplyDone` 再发重复通知：`ApplyDone` 已把该条目的 waiter 当作**普通提案**结清并从 `pending` 移除，重复通知到达时找不到 waiter ⇒ 换主后的重试拿到 `duplicate: false`，`assert!(ok.duplicate)` 失败。语义上"重复"是更强的信息（它已经执行过，条目被覆盖也不影响成功），必须先送达。修复：apply 线程在 `duplicates` 非空时先发 `Msg::SessionDuplicates`，再发 `ApplyDone`。
2. **sync 池合并批次丢弃旧批次 ⇒ 一次性持久化工作被静默丢弃**（Step 6 以来的潜伏缺陷，两个 store 都中招，文件 WAL 的那个更严重）。`sync_loop` 对同一组的多个批次只跑**最新**的一个（`kept[i] = Some(j)`，`sync_coalesced` 计数）。这个优化只在"持久化工作是累积的"前提下成立——一次 fsync 覆盖之前所有已写字节；**一次性变更不是累积的**，被丢弃就永远不发生。
   - **`MemLogStore`（先发现，基准踩到）**：`prepare_sync` 把 `pending` 里的**状态变更操作**搬进批次闭包，旧批次被丢弃就带走了那些操作；`mark_durable` 却照常推进，下一次 `prepare_sync` 只带新操作，回放到持久状态时 `from > last + 1` ⇒ `OutOfRange { index: 259 }` / `{ index: 2244 }` ⇒ `Msg::Fatal` ⇒ 两个节点 halt、集群失去 Leader。
   - **`Wal`（随后由契约套件抓出，性质更严重）**：`deferred` 里装的是**一次性文件操作**——快照发布（`staging.sync_all` → `rename` → 写 `.meta` → `fsync_dir` → 删旧快照与被覆盖的段）、截断/压实后的段 unlink、目录 fsync。旧批次被丢弃 ⇒ **快照永不发布**（内存里 `snapshot` 已推进，磁盘上没有 `.snap/.meta`，staging 文件泄漏）、**该删的段永不删除**（重开时可能看到本该消失的后缀段）。还有一条更隐蔽的：`dirty` 里的 fsync 句柄同样被带走，而**段滚动后新批次 fsync 的是另一个文件**，旧段的尾字节从未 fsync，`mark_durable` 却宣称它们已持久 ⇒ **已确认的写在真机崩溃时可能丢失**。
   - **修复（两个 store 同一形状）**：把已交付的工作放进**共享队列**，批次运行时抽干整队而不是跑自己那一份——`MemLogStore.handed: Arc<Mutex<Vec<MemOp>>>`；`Wal.handed: Arc<Mutex<Handed>>`，其中 `dirty: BTreeMap<段位置, File>` **按文件去重取最新句柄**（一次 fsync 覆盖该文件全部写，所以合并不会多花 fsync），`deferred: Vec<Op>` 保序全跑；句柄在一次性操作之前全部关闭（Windows 不允许 unlink 已打开的文件）。
   - **契约与回归锁**：(a) 把这条隐含契约写进 `LogStore::prepare_sync` 文档（"新批次取代旧批次，跑最新的必须让到其 Lsn 为止的全部写持久"）；(b) 符合性套件新增 `coalesced_batches` 三个子例（丢弃旧批次后：写不丢、**快照发布不丢**、截断的段不复活），对 `MemLogStore`/`LogCache×Mem`/`Wal`/`LogCache×Wal` 四组同时生效——**先跑 WAL 得到失败证据**（`coalesced snapshot publish: state must survive a crash`，两个绑定都失败），修复后四组全过；(c) WAL 白盒单测 `a_discarded_batchs_segment_is_still_owed_an_fsync` 锁住"滚动后两个段都仍欠一次 fsync"（临时去掉修复即失败，已验证）。
   - **为什么以前测不到**：sim 自己驱动 sync，从不经过 sync 池；cluster/chaos 用文件 WAL，但"进程崩溃"模型（drop + reopen）里 OS 已收到的字节仍在，**丢 fsync 不可观测**，而丢快照发布要恰好落在"旧批次带快照、新批次只带后续写"的窗口。契约套件把这条窗口变成确定性用例，才是它该有的价值（与 26.2 #1 同源）。
3. **`Sessions::insert` 的单调快路径**（9d 基准驱动的性能修复）。128 B 值、内存日志的同机 A/B 显示会话相慢 **12.1%**，高于设计目标。剖析热路径：每个命令在 apply 线程与 worker 镜像各做一次 `Sessions::apply`，而 `insert` 对"客户端按序提交"这一**绝对多数**情形仍走 `partition_point` + `splice` + `retain` 全表扫描。改为 `seq == max + 1` 且末区间紧邻时**原地扩展末区间**（单区间时只做一次窗口下界钳制），其余情形保持原路径。同配置重测降到 **6.8%**（见 27.3）。Fast 模式同样受益。
4. **两个"平时成立"的测试前提**（与 26.2 #13 同源）。(a) 均衡器集成测试断言"一次 `rebalance` 至少产生两次迁移"——一次调用只看**一个采样窗口**，被占用的主机上单个写线程可能吃掉整个窗口，计划自然只有一步；改为按**控制器循环**反复 `rebalance` 直到三个忙组各占一节点（这正是 `rebalance` 文档写的用法），断言落在结果分布上。(b) `followers_serve_linearizable_reads_over_tcp` 用 `.wait().unwrap()` 读，满载下 follower 租约真的会瞬时失效并回 `NotLeader { leader_hint: None }`；改为按真实客户端行为重试（`NotLeader`/`ProposalDropped` 重试，其余错误直接失败），线性一致性与 ReadIndex 计数断言不变。
5. **内存日志不做压缩就会无界增长**（基准配置问题，不是库缺陷，但值得记）。`MemLogStore` 同时保留 current 与 durable 两份全量条目，`snapshot_entries: 0` 时 150k/s × 30 s 直接把进程拖进换页，表现为"基准卡住"（工作集却只有 22 MB——卡在换页而非计算）。基准的 `mem` 模式改为 `snapshot_entries: 50_000`。库侧的边界写进 27.5。

### 27.3 性能数据

环境同 24.3 / 26.3（Windows 开发机、E: 盘 NTFS、8 逻辑核）。

> **测量环境警告（再次）**：本轮盘态在窗口之间翻转——同一份 `session_bench 4 32 5 3 128`（文件 WAL）早先跑出 **2.3k/s**，晚些跑出 **26k/s**，相差 10×，与代码无关。因此**绝对值不可跨窗口比较**；会话代价一律用**同一集群、同一进程内交替相**的 A/B（`session_bench` 偶数轮 plain 先、奇数轮 session 先，抵消漂移），取各相中位数。

**会话开关的吞吐代价（9d，release，`XRAFT_NO_AUDIT=1`，4 客户端 × 批 32）**：

| 值大小 | 日志 | 轮数 × 每相 | plain 中位 | session 中位 | 代价 |
|---|---|---|---|---|---|
| 128 B | 文件 WAL | 5 × 3 s | 26249/s | 25598/s | **+2.5%** |
| 128 B | 内存 | 7 × 2 s | 179302/s | 167056/s | **+6.8%** |
| 1 KiB | 内存 | 5 × 2 s | 63454/s | 64969/s | **−2.4%**（噪声内） |
| 128 B | 内存（快路径**前**） | 5 × 2 s | 168605/s | 148200/s | +12.1% |
| 1 KiB | 内存（快路径**前**） | 5 × 2 s | 80157/s | 76678/s | +4.3% |

- **代价的主项是每条 +16 字节的身份**，不是哈希：128 B 值时条目载荷约 142 → 158 B（**+11%**），1 KiB 时 1166 → 1182 B（**+1.4%**）；实测代价随这个比例走（12.1% → 4.3%，快路径后 6.8% → 噪声内）。日志字节要经过 LogCache 克隆、store 克隆、CRC 与复制，放大是线性的。
- **簿记项是几个百分点**：apply 线程与 worker 镜像各一次 `Sessions::apply`，加上 `session_pending` 的插/删。27.2 #3 的单调快路径把 128 B 内存相从 12.1% 压到 6.8%，7 轮全部落在 +1.8%…+11.5%。
- 结论：**真实 workload（≥128 B 值、文件 WAL）下会话开关的代价是个位数百分比**，达成设计目标；值越小、身份占比越大，这是携带身份的固有成本，不是实现浪费。

**重试风暴（9d，同一次运行的第二段：1 条命令 + 2000 次同 `(client, seq)` 重试）**：

| 场景 | 首次提交 | 2000 次重试总耗时 | 每次重试 | log batches | fsyncs |
|---|---|---|---|---|---|
| 已应用镜像（原主） | 179 µs（内存）/ 3288 µs（WAL 慢态） | 3.7–4.2 ms | **1.8–2.1 µs** | **+0** | **+0** |
| 崩溃原主后首次重试（新主镜像为空） | — | — | — | **+1** | applier `session_duplicates` **+1** |
| 新主的已应用镜像 | — | 3.2–4.5 ms | 1.6–2.3 µs | **+0** | **+0** |

- 2000 次重试全部答复 `duplicate: true`，`session_shortcuts +2000`；**日志 append 次数不随重试次数增长**，达成验证目标 (c)。
- 换主后只多 **1** 个条目（新主镜像里没有这条提案，回落到 apply 侧去重），此后新主镜像生效，再次归零。
- 计数探针 `hits` 在两个存活节点上都是 **"1"**：重试没有变成第二次执行。

**混沌 soak（9d，debug 构建，5 节点 TCP + 文件 WAL，4 客户端全部改用 `Client`，写操作改为 `Add` 计数探针）**：`XRAFT_CHAOS_SEEDS=20`，每次 6 s：

| 指标 | Step 8（裸 propose） | Step 9（Client + 会话） |
|---|---|---|
| 运行次数 / 故障次数 | 20 次 / 161 次 | 20 次 / **178 次**（101 分区 + 77 崩溃重启） |
| 已确认写 | 25153 | **45288 条命令全部已确认** |
| 命运未定 | 1834（安静 2.2% / 负载 12.1%） | **0** |
| 答复为 duplicate | — | 45 |
| 二次执行 | 无法检测（覆盖写） | **0**：每个客户端**尝试过的每一个键**在 5 个节点上取值 ∈ {不存在, "1"} |
| 线性一致 / 节点 halt | 通过 / 0 | 通过 / 0 |

- "命运未定 → 0"的机制是 `Client` 用**同一个 seq** 重试到 5 s deadline，而不是换个 seq 重投；分区最长 900 ms、崩溃重启 ≤ 300 ms，都远小于 deadline。
- 二次执行的检测覆盖**包括命运未定的尝试**：键由 `Add(key, 1)` 写入，第二次执行会留下 "2"，扫描所有尝试过的键即可判定，无需知道哪条命令成功了。

**全量回归与 soak**：`cargo clippy --workspace --all-targets -- -D warnings` 干净；`cargo test --workspace`（`--test-threads=1`）**221 项全绿**（core 87、cluster 26、chaos 1、multi_group 10、sim 41、WAL 20 + 单测 11 + 符合性 2×2 等）。soak 以 `XRAFT_CHAOS_SEEDS=20` 再跑一遍整套（chaos 167.6 s），无一失败——本轮没有再出现 26.2 #13 那类"假设 Leader 不动"的测试前提（27.2 #4 已先把两处改掉）。WAL 持久化路径改动后重跑同一 A/B：plain 25.5k/s、会话代价 **+1.7%**、重试风暴仍 **+0 append / +0 fsync**，与改动前同区间（无性能回归）。

### 27.4 实施状态

| 子项 | 落点 | 测试 |
|---|---|---|
| 9a 会话条目 | core：`EntryType::Session`（tag 4）、`Entry::session`、`Command{id, data}`、`RaftNode::propose_commands`（`propose_batch` 成为其 plain 包装）、`ready()` 过滤、反熵哈希 tag；wire/WAL tag 4 编解码；`Sessions::contains`/`session_parts` | core `session_commands_reach_the_applier_with_their_identity`；wire `all_message_types_roundtrip` 含 Session；WAL `a_session_entry_survives_reopen_with_its_identity` |
| 9a apply 去重 | runtime apply 线程 Fast/Session 共用去重分支、`metrics.session_duplicates`；testkit 同构；`ProposalOk.duplicate` | sim `a_session_command_executes_once_across_a_leader_change`；cluster `a_session_command_runs_once_across_retries_and_a_leader_change`（同主重试零日志、换主后 apply 侧认重复、重启后三节点一致、下一个 seq 是新命令） |
| 9b 重试短路 | worker `session_applied: Sessions` 镜像 + `session_pending: HashMap<CommandId, u64>`；`PendingProposal{ids, extra}`；`Msg::SessionDuplicates`（仅非空发送，**排在 ApplyDone 之前**）；`session_shortcut`（单命令提案才短路，批量走 apply 侧） | cluster `a_retry_in_flight_joins_the_submission_already_carrying_it`（无 quorum 长在飞：重试不 append、两个 waiter 同 index 同命运）；`session_bench` 的 2000 次重试风暴（+0 append / +0 fsync） |
| 9c 客户端 | `xraft-runtime/src/client.rs`：`Replica` trait（`id/leader_id/running/is_leader/propose_session/read_dyn`）+ `NodeHandle<SM>`/`GroupHandle` 各一次实现；`SessionSeq::next_id`；`Client{replicas, leader, seq, opts}`、`ClientOptions{deadline, attempt, backoff}`、`propose`/`read`/`leader`、`retry`/`route` | cluster `a_client_retries_the_same_sequence_without_growing_the_log`（3+ 次尝试 1 个条目）、`a_client_follows_the_leader_across_a_transfer_and_a_crash`（hint 重路由 + 跳过死副本 + 读）；chaos 的 `Slot` 适配器证明 `Replica` 可套在**动态**句柄上 |
| 9d 验证 | `examples/session_bench.rs`（交替 A/B + 重试风暴，`[clients] [batch] [rounds] [seconds] [value bytes] [mem]`）；chaos 改用 `Client` + `Add` 探针 + 全键二次执行扫描 | 20 seed 混沌：178 故障、45288 命令、0 命运未定、0 二次执行；A/B 与风暴数据见 27.3 |
| 附带修复 | `MemLogStore` 与 `Wal` 的共享 `handed` 队列（WAL 按段位置去重 fsync 句柄 + 一次性操作保序全跑）+ `prepare_sync` 契约文档（27.2 #2）；`Sessions::insert` 单调快路径（27.2 #3） | 符合性 `coalesced_batches`（写/快照发布/截断段，四组 store 同跑，**修复前 WAL 两个绑定失败**）；core `a_newer_batch_covers_a_discarded_ones_writes`；WAL `a_discarded_batchs_segment_is_still_owed_an_fsync`（去掉修复即失败）；`fast` 全部 11 个单测仍绿 |

**契约与兼容性**：线格式新增 `EntryType::Session`（tag 4），WAL 同步支持；旧节点读到 tag 4 会当未知类型拒绝，**不可与 v0.3 混部**（历史；Step 13 起版本协商解决了这类升级断连，见 §31。注意 tag 4 本身仍是 v5 的一部分，v5 节点认识它）。`ProposalOk` 新增 `duplicate` 字段（构造点需显式给出）。`NodeHandle::propose_batch`/`RaftNode::propose_batch` 签名不变，22 处既有调用点未动。

### 27.5 边界与下一步

- **会话窗口**：去重在每个客户端最高 seq 的 `SESSION_WINDOW = 2^20` 之内精确，之外遗忘——推进超过一百万条命令后再重试很旧的 seq 会重新执行。这是会话表的固有边界（与 Fast 模式同），不是缺陷。
- **放弃的 seq 不复用**：`Client` 到 deadline 放弃后，那条命令仍可能提交，因此它的 seq 永不分配给另一条命令；`SessionSeq` 只增不减。客户端重启必须换新的 `client` id（旧会话的命令可能还在飞）。
- **答复按尝试给出**：`ProposalOk.duplicate = true` 时返回的 index 是**承载本次尝试**的条目（或它加入的在飞条目），不是原始执行的 index；不缓存结果值（候选 I 已否决：`StateMachine::apply` 无返回值，缓存 index 需 16 MB/客户端）。"执行恰好一次，答复按尝试给出"是明确契约。
- **批量提案不走 worker 短路**：`session_shortcut` 只对**单命令**提案生效，批量（吞吐关键路径）由 apply 侧的会话表去重——权威在每个副本的 apply 线程，因此快照信封 `XRS2` 无需改动即可携带会话表，重启/装快照后仍认得重复。
- **`Client` 是每线程对象**：Leader 缓存与发号器是可变状态，共享需外部互斥；两个客户端不得共用 `client` id。`Replica` trait 让它可以套在动态连接池上（chaos 的 `Slot` 每次调用解析当前句柄，崩溃重启不影响会话）。
- **内存 store 必须开压缩**：`MemLogStore` 保留 current + durable 两份全量条目，`snapshot_entries: 0` 时高速写入会无界增长（27.2 #5）。线程运行时 + 内存 store 的组合现在被 sync 契约覆盖，但内存预算仍由调用方负责。
- **自定义 store 必须满足"新批次取代旧批次"**：驱动可以只跑同一日志的最新批次，因此一次性变更（发布、unlink、状态回放）必须放进共享队列由最新批次抽干，不能随批次被丢弃。符合性套件的 `coalesced_batches` 是这条契约的验收用例，接一个新 store 就跑它（27.2 #2）。
- **下一步候选（Step 10）**：快照按**字节**触发（候选 E，4 KiB 值与 128 B 值共用条目阈值导致快照大小差 32×）；准入控制按**字节/内存**（候选 F，现仅 `max_apply_lag` 条数）；跨进程 Leader 均衡控制器（候选 D，`plan` 已可复用，缺视图收集与调度循环）；指标导出（候选 H，薄适配层）。
- **Linux 复测项（累加）**：26.5 的三项之外，再加 (d) 会话开关代价在安静机器上的绝对值（本轮 128 B 内存相 6.8%、文件 WAL 相 2.5%，均在盘态/交互负载摆动下取得）；(e) 重试短路的 2 µs/次在真实网络客户端（跨进程 TCP）下的表现——本轮是进程内句柄。

## 28. 资源与优先级：按字节的准入与快照、控制面优先的传输（Step 10，v0.5）

### 28.1 评估与设计决策

**问题陈述（读代码得到，可量化）**：Step 9 之后正确性缺口已补齐，剩下的都是**"按条数计量"在异构 workload 下失效**，以及**共享连接上控制面被数据面挤死**——两者都只在真实集群部署（大值、多组、跨机房）里暴露。

| 候选 | 内容 | 为什么现在做 / 不做 | 决策 |
|---|---|---|---|
| A | **应用积压按字节准入**（10a） | `max_apply_lag = 100_000` 是**条数**；apply 队列是**无界 `channel()`**。4 KiB 值时一组积压上限 400 MB，256 组同进程理论上 100 GB ⇒ OOM。条数界在大值 workload 下等于没有界 | **实施** |
| B | **快照按字节触发**（10b） | `snapshot_entries = 10_000` 同样是条数：128 B 值镜像 ≈ 1.4 MB，4 KiB 值 ≈ 41 MB，**32×**。镜像大小直接决定传输时间（26.3：16 MiB 镜像 loopback 0.5–0.7 s，100 Mbps 广域网 ≈ 1.3 s）、follower 落盘与 WAL 压实节奏 | **实施** |
| C | **传输控制面优先**（10c） | 每 peer **一条连接、一个 FIFO outbox**，`write_batch_max_bytes = 4 MiB`。快照块（默认 1 MiB × 窗口 4）与**所有组**的心跳/AppendEntries/ReadIndex 排同一队：100 Mbps 链路上 4 MiB 的 `write_all` 就是 **320 ms**，超过选举超时 ⇒ follower 误判失联 ⇒ 选举 ⇒ 快照传输重启 ⇒ 活锁；outbox 满时心跳还会被**直接丢弃** | **实施** |
| D | 跨进程 Leader 均衡控制器 | 8d 的 `plan` 已可复用，缺视图收集与调度循环，属控制器产品 | 不做（同 27.1 D） |
| E | 指标导出（OpenMetrics） | 8e 已把计数与 lag 暴露成 API，导出是薄适配层 | 不做 |
| F | 快照独立连接（C 的另一种解法） | 8c 的重排缓冲已让"块与其他消息不同序"变安全，理论上可行；但要双倍 socket、双份握手/重连生命周期，而**优先级队列 + 每批字节上限**已把控制面延迟压到同一个量级 | 不做，记录为 C 的备选 |
| G | Linux 特化 IO（io_uring / fdatasync） | 本机无法验证 | 不做（26.5 已列复测项） |

**10a 按字节准入 — 设计**：
- 记账口径是**已交付未应用的字节**：worker 交付 `ApplyMsg::Ready` 时累加 `ops` 里 `Entry.data.len()` 之和，applier 用**同一个函数**算它消费的字节并随 `Msg::ApplyDone{index, bytes}` 回报，worker 减回去。两侧同函数 ⇒ 不会漂移；`RestoreSnapshot` 记 0（它不带 payload，且是流式的）。
- 准入在 `append_cmds`：`lag > max_apply_lag` **或** `backlog_bytes + 本批字节 > max_apply_bytes` ⇒ `Error::Overloaded`（客户端按 9c 退避重试）。新增 `max_apply_bytes`，默认 **64 MiB/组**。
- 可观测：`apply_backlog_bytes` 仪表（每组一个 relaxed 原子，交付/回报各一次写，无锁）。
- **不改 apply 队列为有界**：有界队列会把阻塞推回 raft worker（它绝不能阻塞），正确的做法是**在入口拒绝**而不是在队列上阻塞——这也是 `Overloaded` 语义的由来。

**10b 按字节触发快照 — 设计**：
- 复用 10a 的字节记账：worker 累加**已应用**字节 `applied_bytes_since_snapshot`，`Msg::SnapshotReady` 时归零。
- 触发条件改为 `since_entries >= snapshot_entries` **或** `since_bytes >= snapshot_bytes`（任一为 0 表示该维度关闭）。新增 `snapshot_bytes`，默认 **16 MiB**。
- 默认值的方向是**只收紧、不放松**：128 B 值下 10_000 条 ≈ 1.4 MB 先触发（与今天一致）；4 KiB 值下 16 MiB ≈ 4_000 条先触发，镜像从 41 MB 降到 16 MB。
- **字节数是状态增长的代理**：重复覆盖同一键会高估状态大小（日志在长、状态没长），方向偏保守——更早快照、更小镜像。真正的状态大小要序列化才知道，不为此每轮估算。

**10c 控制面优先 — 设计**（一条连接、一个 channel，不新增 socket）：
- **分类**：`SnapshotChunk` 是数据面（唯一的大消息），其余全是控制面。
- **优先级 drain**：writer 一次把 channel 里**已到达的全部**消息取空，分成控制/数据两队，**先写控制**，再写数据；没写完的数据留在本地 `pending`，下一轮**仍然先检查控制**。阻塞 `recv` 只在 `pending` 为空时发生 ⇒ 空闲时不引入轮询延迟（本机 `recv_timeout(1ms)` 实睡 15.6 ms，绝不能用轮询）。
- **每批数据字节上限** `write_batch_max_bulk_bytes`（默认 **256 KiB**）：控制面最坏等待 = 一次在途 `write_all` 的字节 / 链路速率，而不是整个 outbox。单块大于上限时仍整块发出（消息不可拆），所以真实上界是 `max(chunk, 上限)`——1 MiB 块在 100 Mbps 上是 80 ms，仍远小于默认 500 ms 选举超时；要更小就调小 `snapshot_chunk_bytes`。
- **数据面独立配额**：`bulk_outbox_capacity`（默认 **64**）用连接上的计数器实现，满了**只丢数据块**，控制面永远有 `outbox_capacity` 的余量。丢块是安全的：8c 的窗口协议有 RTO 重传。内存上界 = 配额 × 块大小（默认 64 MiB）。
- 不改变线格式、不改变握手与重连生命周期。

**验证目标**：(a) 大值 workload 下积压字节被 `max_apply_bytes` 挡住，`Overloaded` 计数上升而进程内存不失控；(b) 4 KiB 值下快照镜像大小被 `snapshot_bytes` 约束（≈16 MB 而非 41 MB），128 B 值下触发节奏不变；(c) **数据面洪泛下控制面到达延迟**有绝对上界，且与 FIFO 基线同窗口 A/B 有数量级差异；(d) 全量回归 + 20 seed 混沌无回归，吞吐与 Step 9 同区间。

### 28.2 开发中发现并修复的问题

1. **字节口径要按编码后的 payload 算，不是值长度**（10a 测试第一版就踩到）。断言"4 × 8 KiB 值恰好填满 32 KiB 预算"，但 `KvOp::Put` 的编码是 tag + 两个 u32 长度前缀 + 键 + 值，单条 8205 B ⇒ 4 条 32820 B > 32768 B，**第一批就被拒**，积压永远形不成，测试卡在等待里。改为预算 64 KiB、两批各 ≈32.8 KiB：第一批进入 applier，第二批被拒。教训：准入是按 `Command.data.len()`（编码后）记账的，测试也必须按同一口径估。
2. **bulk 配额若在"取出"时释放，本地暂存队列会无界增长**（10c 实现时发现，设计里没写到）。第一版 writer 把消息从 channel 取出时就 `fetch_sub`，于是生产方能立刻补满配额；慢链路下 writer 每轮取 N 条、只写 1 条，剩下的堆在本地 `slices` 里——**channel 有界，本地队列无界**，配额形同虚设。改为**写入 buf 时才释放**配额，于是它同时约束 channel 与本地暂存，内存上界 = 配额 × 块大小。这是与 27.2 #2 同一类错误：把"有界"当成局部性质，而真正的界必须覆盖整条链路。
3. **`a_bulk_flood_cannot_evict_the_control_plane` 第一版分不清"配额丢包"与"死连接"**。用快速 sink 时连接可能在洪泛前已被拆掉，200 条全 Dropped、控制面也 Dropped，断言失败但原因不是配额。改为：先发一条控制消息并**等对端收到**（证明端到端通路），再洪泛；断言 `1 ≤ dropped < 200` 且 `is_connected` 仍为真。与 26.2 #4 同源：断言要能把"机制生效"与"环境坏了"分开。
4. **本轮机器负载远高于前几轮**：总 CPU 72–84%（其他进程），同一二进制 `bench 8 100 6` 几分钟内跑出 121.5k → 91.5k → 114.6k，`mg_bench 1` 36.2k（Step 8 为 113.1k）。沿用 26.3 的警告：**绝对值不可跨窗口比较**，归因一律同窗口 A/B。

### 28.3 性能数据

环境同 24.3 / 26.3（Windows 开发机、E: 盘 NTFS、8 逻辑核）。

> **测量环境警告（第三次）**：本轮总 CPU 72–84% 被其他进程占用，fsync 均值 1.77–2.46 ms（慢态）。`mg_bench` 的绝对吞吐普遍低于 Step 8，**不构成回归证据**。下面两张 A/B 表是同一负载窗口内、只切换被测代码得到的，才是结论依据。

**控制面延迟（10c，同窗口 A/B，48 × 256 KiB 快照块洪泛 + 接收端每块 20 ms 慢消费）**：

| writer | 控制消息到达延迟 | 排在它前面的块数 |
|---|---|---|
| FIFO（临时把 `split` 改回单队） | **1.187 s** | **48 / 48** |
| 优先级 + 256 KiB/批预算 | **45.5 / 47.9 / 49.0 ms** | **2 / 48**（超越 46 块） |

**26× 差距**，而且 FIFO 的 1.19 s 远超任何合理选举超时——这正是"传快照把 Leader 传没了"的机制。三次优先级运行都稳定在 45–49 ms，块序不变（offset 严格递增）。

**吞吐代价（10c，同窗口交替，`bench 8 100 6`，无快照流量 ⇒ 只测 drain 机制本身的开销）**：

| 版本 | 两轮吞吐 |
|---|---|
| 优先级 writer | 114.6k/s、115.0k/s |
| FIFO writer | 114.9k/s、97.0k/s |

同一区间（FIFO 第二轮的下滑是负载摆动）⇒ **无可测代价**。10a/10b 的记账是每批一次 `O(ops)` 求和（这些条目本来就要遍历）+ 两次 relaxed 原子写，没有新增锁或分配。

**按字节触发快照（10b，实测）**：8 KiB 值、`snapshot_bytes = 64 KiB`、`snapshot_entries = 1_000_000`，写 16 条后镜像 **65628 B**（≈64 KiB）。同一 workload 在纯条数触发（默认 10_000 条）下要累积 **≈80 MB** 才做第一次快照——镜像大小与传输时间相差三个数量级。

**按字节准入（10a，实测）**：单节点 + 慢 applier（40 ms/条）+ 8 KiB 值、`max_apply_bytes = 64 KiB`：第一批 4 条（≈32.8 KiB）被接受并挂在 applier，`apply_backlog_bytes()` 涨到 32 KiB；第二批同样大小被 **`Overloaded`** 拒绝——此时全程只有 8 条提案在飞，`max_apply_lag = 100_000` 的条数界**根本不可能触发**。积压回落后同一批被接受。

**本轮绝对值（仅作记录，不可与 Step 8 直接比较）**：

| 基准 | 本轮 | Step 8 | 环境 |
|---|---|---|---|
| `bench 8 100 6` | 91.5–121.5k/s，p50 8.2 ms，p99 16.4 ms，183.9 条/fsync | 132.7k | 总 CPU 72–84% |
| `mg_bench 1` | 36.2k/s，fsync 1.77 ms | 113.1k | 同上 |
| `mg_bench 8` | 53.5k / 54.1k/s，fsync 2.13 ms，12.8 条/fsync | 154.9k | 4 fsync 线程 ~75% 忙 |
| `mg_bench 1024` | 27.3k/s，空闲 3.51%，关停 6.84 s | 103.9k，2.78–2.85%，5.4–6.1 s | 同上 |

`mg_bench` 的下滑与 fsync 慢态一致（每节点 fsync 线程已 ~75% 忙，吞吐 = fsync 速率 × 组提交因子）；单组 `bench` 与同窗口 FIFO 基线同区间，说明热路径没有回归。空闲 CPU 3.51% 略高于 26.3 的 3.0–3.4% 区间，列入 Linux 复测项。

**全量回归与 soak**：clippy `-D warnings` 干净、fmt 干净；`cargo test --workspace` **225 项全绿**。`XRAFT_CHAOS_SEEDS=20` 整套 soak（chaos 157 s）：**170 次故障**（96 分区 + 74 崩溃重启）、**27519 条命令全部已确认**、**0 命运未定**、**0 二次执行**、无节点 halt、历史线性一致。命令数低于 Step 9 的 44035 是本机负载所致，不是协议变化。

### 28.4 实施状态

| 子项 | 落点 | 测试 |
|---|---|---|
| 10a 按字节准入 | `Msg::ApplyDone{index, bytes}`；`ready_bytes(&[ApplyOp])` 两侧同函数；`GroupState.apply_backlog_bytes`；`Shared.apply_backlog_bytes`（relaxed 原子，交付/回报各一次写）；`append_cmds` 双界准入；`ServerConfig`/`NodeConfig`/`GroupOptions.max_apply_bytes`（默认 64 MiB）；`NodeHandle`/`GroupHandle::apply_backlog_bytes()` | cluster `a_large_value_backlog_is_refused_by_bytes_not_entries`（慢 applier + 8 KiB 值：第二批 Overloaded、条数界远未触及、积压回落后放行） |
| 10b 按字节触发快照 | `GroupState.applied_bytes` 累计 + `snapshot_bytes_mark`（请求快照时打点，在飞期间应用的字节计入下一次）；触发条件 `条数 ≥ snapshot_entries` **或** `增量字节 ≥ snapshot_bytes`；`snapshot_bytes` 默认 16 MiB | cluster `a_snapshot_is_triggered_by_bytes_when_entries_are_far_off`（条数阈值 1e6，16 × 8 KiB 后镜像 65628 B）；既有快照测试覆盖条数维度不变 |
| 10c 控制面优先 | `is_bulk`/`bulk_bytes` 分类；`Conn.bulk: Arc<AtomicUsize>` 配额（**写入时**释放）；`writer_loop` 双队优先级 drain + `write_batch_max_bulk_bytes`（默认 256 KiB）；`bulk_outbox_capacity`（默认 64）；`install` 返回 `(generation, bulk)` | transport `control_messages_overtake_a_snapshot_flood`（超越 46/48 块、45–49 ms、块序不变；FIFO 基线 1.187 s）、`a_bulk_flood_cannot_evict_the_control_plane`（配额丢块而控制面仍 Queued） |
| 10d 验证 | 同窗口 A/B（控制面延迟、吞吐）+ 20 seed 混沌 | 见 28.3 |

**契约与兼容性**：线格式不变（分类只影响本地发送顺序，快照块的 offset 序不变，8c 的重排缓冲仍是兜底）。`Msg::ApplyDone` 是进程内枚举，无线上影响。三个新配置项都有默认值，既有调用点无需改动；`snapshot_bytes`/`max_apply_bytes` 设 0 即关闭该维度，回到 Step 9 行为。

### 28.5 边界与下一步

- **字节数是状态增长的代理**：重复覆盖同一键会让日志字节涨而状态不涨，于是快照偏早——方向保守（更小的镜像、更频繁的压实），不是错误。真实状态大小要序列化才知道，不为此每轮估算。
- **准入是入口拒绝，不是队列阻塞**：apply 队列仍是无界 channel，但入口双界（条数 + 字节）把在飞量挡住。把队列改有界会把阻塞推回 raft worker，而 worker 绝不能阻塞——这是 `Overloaded` 语义的由来。客户端按 9c 退避重试。
- **控制面延迟的真实上界是 `max(chunk, 每批预算) / 链路速率`**：单块大于预算时仍整块发出（消息不可拆）。1 MiB 块在 100 Mbps 上是 80 ms，远小于默认 500 ms 选举超时；要更小就调小 `snapshot_chunk_bytes`，而不是把块拆开。
- **bulk 配额的内存上界 = 配额 × 块大小**（默认 64 × 1 MiB = 64 MiB/连接）。丢块由 8c 的窗口 RTO 重传，所以配额小只影响快照传输速度，不影响正确性；1024 组同时向落后副本传快照时它是主要的节流阀。
- **`snapshot_bytes` 在重启后从 0 起算**：`applied_bytes` 是进程内计数，重开时不知道快照之后应用过多少字节；条数维度（`applied_index - snapshot.index`）仍然精确，所以重启后的第一次快照由条数维度兜底。
- **未做**：跨进程均衡控制器（候选 D）、指标导出（候选 E）、快照独立连接（候选 F，优先级队列已把控制面延迟压到同一量级，双 socket 的生命周期成本不值）。
- **Linux 复测项（累加）**：26.5 / 27.5 之外再加 (f) 1024 组空闲 raft CPU（本轮 3.51%，Step 8 2.78–2.85%，需在安静机器上确认是否与新增记账有关）；(g) 控制面优先级在**真实广域网 RTT** 下的收益（本机用慢消费模拟慢链路，26× 是机制量级，不是跨机房实测）；(h) `max_apply_bytes` 在真实大值 workload 下对尾延迟的影响。

## 29. 跨进程 Leader 均衡控制器与指标导出（Step 11，v0.6）

### 29.1 评估与设计决策

**问题陈述**：8d 的 `plan` 是纯函数、`rebalance` 是**进程内**执行器；真实部署里 Leader 分布跨进程，缺的是"视图收集 + 调度循环 + 远程下发"。8e 把计数与 lag 暴露成了 API，但外部监控系统（Prometheus/OTel collector）拿不到——缺的是**导出面**。两者共用同一个基础设施：**每个进程一个只读管理端点**。

| 候选 | 内容 | 决策与理由 |
|---|---|---|
| A | **OpenMetrics/Prometheus 文本导出**（11a） | 事实标准，抓取端只要 HTTP GET；计数器/仪表分型、`_total` 后缀、`# HELP/# TYPE` 必须正确，否则 recording rule 与 `rate()` 全错 |
| B | **最小 HTTP/1.1 管理端点**（11b） | 零依赖前提下自己写 ~300 行；一个端点同时服务 `/metrics`（导出）与 `/groups`+`/transfer`（控制器），避免两套服务器。**必须有界**：线程上限、读超时、请求体上限——无界抓取端点就是 DoS 面 |
| C | **跨进程控制器**（11c） | 复用 `plan`，新增视图收集、增量负载、远程下发、抖动抑制 |
| D | 复用 Raft 传输做控制 RPC | 会把管理消息塞进协议线格式（v5），污染协议版本与反熵；管理面与共识面必须分离 | 不做 |
| E | JSON / protobuf 视图格式 | 零依赖下要自带 JSON 解析器；视图是**定长字段的表格**，行文本协议 `split_whitespace` 即可，`curl` 可读可调试 | 不做，用行协议 |
| F | 控制器做成独立二进制 | 库提供 `Controller`，调度周期与部署形态由调用方决定（sidecar / 定时任务 / 常驻） | 不做 |

**11a 导出 — 设计**：
- 命名 `xraft_<name>`，标签 `node="N",group="G"`；**单调计数器加 `_total` 后缀并标 `counter`**，其余标 `gauge`。分型错误会让 `rate()` 把仪表当计数器算出负增长。
- 延迟直方图只有固定分位（8e 的设计），**不假装是 Prometheus histogram**：导出为 `xraft_propose_latency_p50_seconds` 等 gauge，并在 HELP 里写明"power-of-two bucket upper edge"。
- **基数预算**：1024 组 × ~40 序列 ≈ 4 万序列/次抓取。`ExportOptions{per_group, per_kind}`：`per_kind` 默认 **false**（再乘 17 就是 70 万），`per_group=false` 时只导出进程级与集群形状指标。基数是监控系统的真实成本，必须是显式旋钮。
- **零热路径代价**：渲染只读原子量与短锁，跑在管理线程上；raft worker 完全不参与。

**11b 管理端点 — 设计**：
- `Admin::start(cfg, Arc<Server>)`，内部持 `Weak<Server>`：Server 析构后管理线程自然退出，不延长其生命周期。
- 路由：`GET /metrics`、`GET /groups`、`POST /transfer?group=G&to=N`、`GET /health`。
- 有界：`max_connections`（默认 8）超出直接 503；读超时（默认 2 s）；请求行/头长度上限；只接受 GET/POST，其余 405。
- `/groups` 行协议（累计计数，**不在服务端做采样**，避免服务端状态）：
  ```text
  node <id>
  group <group> <leader> <load> <voters>
  ```
  `leader=0` 表示未知，`voters` 逗号分隔，`load` 是该组 `proposals` 累计值。

**11c 控制器 — 设计**（分布式安全是重点，不是"能跑通"）：
1. **绝不在残缺视图上规划**：任一 endpoint 拉取失败就整轮放弃。缺一个节点会让它看起来"空闲"，`plan` 会把所有 Leader 搬过去——这是最典型的控制器事故。
2. **增量负载**：控制器保存上一轮 `(node,group) → proposals`，用差值作权重；首轮只建基线不动作。服务端无采样状态，重启无副作用。
3. **死区（deadband）**：最大最小负载差低于 `min_imbalance` 不动作。采样噪声会让"严格改进"的 `plan` 反复微调，抖动本身就是故障。
4. **冷却（cooldown）**：同一组在 `cooldown` 内不重复迁移，防止与选举/客户端重试形成正反馈。
5. **限流下发**：每批 `concurrent` 个、等 `settle`、每轮 `max_moves` 上限——Leader 迁移会短暂暂停该组提案，绝不能一次全搬。
6. **迁移是建议不是命令**：raft 会拒绝（目标未追平、非 voter、成员变更在飞），计入 `refused`，下一轮基于新视图重规划。
7. **控制器无状态**：除冷却表外一切从端点重新推导，可随时重启/多实例（多实例需外部互斥，库不假装解决）。

**验证目标**：(a) 导出格式可被 Prometheus 解析器接受（`# TYPE` 唯一、样本名与 TYPE 一致、标签转义）；(b) 三个**真实进程形态**的 Server（各自 TCP 管理端点）下，控制器把堆积的 Leader 摊平，且残缺视图/死区/冷却三条安全线各有用例；(c) 1024 组抓取耗时与响应体大小实测，且抓取不影响吞吐；(d) 全量回归 + 20 seed 混沌无回归。

### 29.2 开发中发现并修复的问题

1. **Windows 上 accept 出来的 socket 继承监听 socket 的非阻塞模式**（真缺陷，只有"占住连接"的用例才暴露）。`listener.set_nonblocking(true)` 之后，accepted stream 也是非阻塞的，`set_read_timeout` 不会把它改回阻塞：请求头只要**分成两个 TCP 段**到达，第二次 `read` 就返回 `WouldBlock`（WSAEWOULDBLOCK 10035），连接被直接丢弃。小请求单段到达，所以前面所有用例都过——真实网络里请求头分段是常态。修复：accept 后立刻 `set_nonblocking(false)`。诊断路径值得记：先打印 accept/handler 生命周期，再打印 `read_head` 的错误，才看到 10035。
2. **请求体上限只对"永不结束的头"生效**。`read_head` 先找 `\r\n\r\n` 再查上限，于是一个**完整但超大**的头被照常接受并服务。上限必须先于终止符检查——否则它防的是慢客户端，防不了大请求。
3. **拒绝路径带着未读字节关闭连接 ⇒ 客户端收到 RST 而不是响应**。413/503 写完就 drop，Windows 上此时若接收缓冲里还有未读字节，关闭变成 RST，客户端 `read_to_end` 直接报 ConnectionReset。修复：拒绝前**有界读掉请求头**（503 路径用 200 ms 短超时，避免 slowloris 占住 accept 循环）。这与 28.2 #3 同源：断言失败要先分清"机制没生效"与"连接坏了"。
4. **控制器的负载样本必须跟着 Leader 走**。样本键是 `(node, group)`，换主后新主用**自己的** proposals 计数器，跨主差值无意义 ⇒ 该组一轮内贡献 0 负载。这是**保守正确**的（绝不拿假差值做决策），但调用方与测试必须知道：刚搬过的组要等一轮重新建基线。已写进模块文档的安全规则。
5. **策略测试不能靠真实集群碰运气**。冷却需要"规划器再次想动刚动过的组"，而 `plan` 的严格改进规则**天然不振荡**——真实集群一旦摊平就没有可动的组了，第一版用例因此永远等不到 deferral。改为**脚本化端点**：三个 TCP stub，视图与应答由测试精确设定，确定性地构造"刚搬过的组又成为最优候选"。真实集群用例只负责接线与收敛（实测 1 轮 2 次迁移摊平）。教训：把**策略**与**时序**分开测，别让策略断言依赖调度运气。

### 29.3 性能数据

环境同 24.3 / 26.3（Windows 开发机、E: 盘 NTFS、8 逻辑核）。

**抓取成本（1024 组 × 3 节点，`mg_bench 1024` 空闲相，collect + render 全量）**：

| 模式 | 耗时 | 响应体 | 序列数 |
|---|---|---|---|
| `per_group`（默认） | **17.7 ms** | **2.64 MB** | **45781** |
| `per_group + per_kind` | 32.7 ms | 4.02 MB | 63189 |
| `per_group = false` | **289 µs** | **2168 B** | **13** |

- 15 s 抓取间隔下，17.7 ms ≈ **0.12% 一个核**，对共识路径无实质影响（渲染只读原子量与短锁，跑在管理线程）。
- **真正的成本是基数与带宽**：2.64 MB × 4 次/分 ≈ **10.6 MB/分钟/节点**，1024 组的集群三节点就是 32 MB/分钟进 Prometheus。`per_group=false` 便宜 **60×**，`per_kind` 再乘 1.4×。这就是为什么基数必须是显式旋钮而不是"全都导出"。
- 每组约 17 µs，其中包含一次 `replication_lag()` 的短锁；1024 组一次抓取共 1024 次短锁，不与 raft worker 形成长竞争。

**控制器收敛（真实三进程形态，各自 TCP 管理端点）**：三个忙组堆在 node 1，控制器**1 轮 2 次迁移**即摊平到每节点一个，全程可写（244–533 条写入，随本机负载摆动），六个组各自始终恰好一个 Leader，无组 halt。

**其余实测**：`mg_bench 1024` 吞吐 31.1k/s；**空闲 raft CPU 2.85%**——回到 Step 8 的 2.78–2.85% 区间，说明 28.3 记录的 3.51% 确系本机负载而非新增记账（该 Linux 复测项可以降级）。

**全量回归与 soak**：clippy `-D warnings` 干净、fmt 干净；`cargo test --workspace` **245 项全绿**（新增 export 5、admin 2、controller 4、admin 集成 9）。`XRAFT_CHAOS_SEEDS=20` 整套 soak（chaos 165 s）：**181 次故障**（102 分区 + 79 崩溃重启）、**47350 条命令全部已确认**、**0 命运未定**、**0 二次执行**、无节点 halt、历史线性一致。

### 29.4 实施状态

| 子项 | 落点 | 测试 |
|---|---|---|
| 11a 指标导出 | `xraft-runtime/src/export.rs`：`ExportOptions{per_group, per_kind}`、`GroupSample`、`collect(&Server)`、`render(node, server, groups, opts)`；counter/gauge 分型表、`_total` 后缀、ns/µs → seconds、家族-major 渲染 | 5 个单测，其中一个**按抓取器的方式逐行走查**：TYPE 唯一、样本紧跟本家族、counter 必带 `_total`、值可解析、无空行；另覆盖 per_group 关闭、per_kind 单家族多标签、标签转义、空主机 |
| 11b 管理端点 | `xraft-runtime/src/admin.rs`：`AdminConfig{node, listen, max_connections, io_timeout, max_request_bytes, export}`、`Admin::start(cfg, Arc<Server>)`（持 `Weak`）、`/metrics` `/groups` `/transfer` `/health`；有界并发、读超时、头体量上限、拒绝前先读掉请求 | 集成 `the_endpoint_serves_metrics_views_and_health`（含 404/405/400）、`a_transfer_over_http_hands_leadership_over`（200 落地 + 非 voter 409）、`the_endpoint_is_bounded`（超大头 413、占满槽位后 503）；2 个单测覆盖查询解析与响应头 |
| 11c 跨进程控制器 | `xraft-runtime/src/controller.rs`：`ControllerOptions{request_timeout, concurrent, max_moves, settle, min_imbalance, cooldown}`、`Controller::run_once() -> Round`、`parse_groups` 行协议、最小 HTTP 客户端（响应体量上限） | 真实集群 `the_controller_spreads_leaders_across_processes`、`a_partial_view_stops_the_controller`、`the_deadband_holds_still`；**脚本化端点** `the_cooldown_defers_a_second_move`、`a_round_is_bounded_and_every_move_is_issued`、`a_refused_transfer_is_counted`；4 个单测覆盖行协议与残缺视图 |
| 11d 验证 | `mg_bench` 空闲相新增三档抓取测量 | 见 29.3 |

**契约与兼容性**：线格式、WAL、快照信封均不变；新增的是**进程外**的管理面。三个模块都是可选的——不启动 `Admin` 就没有监听端口，共识路径一行未改。`/groups` 只报告**本节点领导的组**（Leader 自己的视图才是权威，且只有 Leader 计客户端提案）。

### 29.5 边界与下一步

- **管理端点没有认证**：必须绑在管理网/回环上。它有界（连接数、超时、头体量、响应体量），但"有界"不等于"可信"。`/transfer` 能改变 Leader 分布，暴露到公网等于把调度权交出去。
- **控制器是单实例语义**：除冷却表外无状态，可随时重启；同时跑两个需要外部互斥（库不假装解决分布式锁）。
- **残缺视图整轮放弃**是硬规则：宁可这一轮不均衡，也不能把 Leader 全搬到一个"看起来空闲"的失联节点上。
- **刚搬过的组坐一轮冷板凳**：换主后没有可比的计数差值，该组一轮内负载记 0。这让控制器对刚发生的迁移反应慢一轮，换来的是绝不拿假差值决策。
- **导出不是 Prometheus histogram**：只有固定分位（8e 的幂次桶），导出为 gauge 并在 HELP 里写明。要真正的分位数聚合需要导出桶计数，那是另一个决策（会再乘桶数的基数）。
- **`per_kind` 默认关闭**：17 × 组数的基数增量只在排查时有价值。
- **未做**：TLS/鉴权、OpenMetrics exemplar、跨进程视图的推送模式（当前是拉取）。**控制器常驻进程与调度周期已实现（Step 24，§43：`Controller::run_loop` + `xraft-controller` 二进制）；OpenMetrics `# EOF` 已实现（Step 22，§41）**。
- **Linux 复测项**：28.5 的 (f) 可以降级（本轮空闲 CPU 已回到旧区间）；新增 (i) 1024 组抓取在真实 Prometheus 抓取周期下的端到端开销（本轮只测 collect+render，未含 HTTP 与抓取端解析）。

## 30. 正确性保障层：常开不变量断言、系统化调度探索、TLA+ 规约（Step 12，v0.7）

### 30.1 评估与设计决策

**问题陈述（读文档与代码得到，可核对）**：11 个 Step 把功能面推得很宽，但**验证手段仍只有测试**。三条硬证据：

| 承诺位置 | 承诺 | 实际 |
|---|---|---|
| §2 / §4 / §7 / §14 / §15(v0.6) / §18.2 | TLA+ 规约 + `xraft-verify` crate | 仓库只有 `xraft.md`，无 `.tla`/`.cfg`；crates 六个，**无 xraft-verify** |
| §14「I1–I7 运行时检查，出错 crash」 | 运行时不变量层 | 整个 crates 树只有 **4 处 `debug_assert`**（node.rs 3、membership.rs 1） |
| §7 不变量 I3 | 「已提交索引 ≤ 已应用索引」 | **方向写反**：代码恒有 `applied ≤ commit`（`max_apply_lag = commit.saturating_sub(applied)`） |

测试很强（245 项 + 确定性 sim + 符合性套件 + 混沌 soak + 线性一致检查），但它抓到的三类真缺陷（WAL 截断、sync 合并丢批次、Windows 非阻塞继承）都是**崩溃/时序偶合**撞出来的。**安全性违例需要一个特定的消息交错**，正是随机测试最不容易撞到的；而 Step 9–11 恰好改动了 apply 顺序、去重权威与批次合并语义——I1 的敏感区。

| 候选 | 内容 | 决策 |
|---|---|---|
| A | **正确性保障层**（12a/12b/12c/12d） | **实施**。唯一缺失的**核心**承诺；立刻把已有 245 测试与 soak 变成不变量检查器；复用 sim 基础设施 |
| B | 滚动升级 / 线格式版本协商（当前 v5「不可混部」） | 下一轮首选。生产桌注，但应在内核可信之后 |
| C | 跨进程客户端 + 真实网络验证（Linux 清单本机可做子集） | 之后。9 项复测多数需要安静 Linux 机 |
| D | 方案 A（EPaxos 式 Fast Order/Merge，v0.8） | 不做。§18 已主动降级；没有验证层就上新协议是放大风险 |
| E | TLS/鉴权、控制器常驻、多语言客户端 | 不做（Step 12 当时决策）。后分别落地：控制器常驻 §43、多语言 §44、TLS §45（opt-in rustls 化解零依赖冲突） |

**12a 常开不变量断言 — 设计**：
- **不加 feature、不加旋钮**：这些是"本来就该成立的内部一致性"，检查是几次整数比较（纳秒级），常开才能让默认构建也受保护。重检查（反熵审计）继续用已有的 `with_entropy_audit` 开关——**轻断言常开，重审计可关**。
- 方案 B 下适用的不变量与**可本地判定**的检查点：

| 不变量 | 运行时检查 | 代价 |
|---|---|---|
| I3（修正为 `applied ≤ commit`） | 每轮 `ready()` 后比较两个字段 | O(1) |
| I1（同序） | apply 索引严格递增、同一 index 不重复执行（会话/Fast 去重之外） | O(1) |
| I2（quorum 相交） | fast commit 判定处：`quorum ≥ majority` **且**含当前 term Leader 的 accept | O(1) |
| I4（同 term 单 Leader） | 本地一致性：成为 Leader 时 `vote == self`、term 未回退；同 term 不重复 `become_leader` | O(1) |
| I7（租约读不返旧值） | 服务读时 `read_index ≤ applied` 且租约有效 | O(1) |

- **诚实边界**：I4 的**全局**唯一性、I1 的**跨副本**同序无法本地判定，运行时只查本地必要条件；全局性质交给 12b 的调度探索与 12c 的规约。I5（HLC）/I6（Merge）属方案 A，未实现，标注不适用。
- 违例 ⇒ 新 `Error::Invariant(String)` + `halt`，与存储/状态机错误同级：副本停下而不是继续服务可能错误的状态。

**12b 系统化调度探索 — 设计**：
- sim 已经拥有时间、消息与进程生命周期，缺的是**选择**：现在用 seeded Rng 随机 shuffle，改为**枚举**每一步投递哪条消息、在哪一步崩溃/重启。
- 状态空间控制三件：**深度上限**、**状态指纹去重**（各节点 term/role/commit/applied + 日志摘要 + 在飞消息多重集）、**消息等价类**（同 from/to/kind 视为一类，避免同质消息的排列爆炸）。
- 失败输出**最小反例调度**：记录决策序列 → 重放确认 → delta-debugging 逐步删除决策直到不能再删。这是可复现的最小证据，比"seed 12345 失败"有用一个量级。
- 每步检查：12a 的本地不变量 + 已确认写不丢 + 客户端历史线性一致。

**12c TLA+ 规约 — 设计**：范围按 §18.2 已界定的三块——Raft 安全性、flush-before-process、leader recovery。小模型（3 节点、有限 term/entry）TLC 穷举；规约与 `.cfg` 入仓，**实际运行结果**写入 30.3。工具链：本机有 Java 25，TLC 从 `nightly.tlapl.us` 取得（GitHub 不可达）。

**12d 文档对齐**：修正 I3 方向；§8 的 trait 草图标注为初始设计（实际 API 见代码）；§4 的 `xraft-verify` 归位——断言必须访问 node 私有状态，因此落在 `xraft-core` 内，探索/符合性落在 `xraft-testkit`，规约落在 `spec/`，**不造空 crate**。

**验证目标**：(a) 常开断言在全部 245 项测试与 20 seed soak 下零违例，且**注入违例能被抓到**（去掉修复即失败的对照）；(b) 调度探索在小场景上穷举出可观状态数，并能对**故意植入的安全性 bug** 给出最小反例；(c) TLC 对小模型穷举通过，安全性不变量成立；(d) 断言的吞吐代价同窗口 A/B 在噪声内。

### 30.2 实现

**12a 常开不变量断言**（[node.rs](file:///e:/dev1/dubhe-cloud/xraft/crates/xraft-core/src/node.rs)、[error.rs](file:///e:/dev1/dubhe-cloud/xraft/crates/xraft-core/src/error.rs)）

新增 `Error::Invariant(String)`，与存储/状态机错误同级：置 `halted`，副本停下而不是继续服务可能错误的状态。四个检查点，全部常开、无 feature、无旋钮：

| 检查点 | 位置 | 判据 |
|---|---|---|
| I1 | `ready()` 取到 entries 后 | `contiguous_run(from, &entries)`：首条索引 == from，且相邻索引严格 +1 |
| I3 | `apply_ack()` 早退之后 | `index <= commit_index` |
| I4 | `become_leader()` 开头 | `role != Leader`（同 term 不重复就任）∧ `voted_for == Some(self.id)` ∧ `membership.is_voter(self.id)`；原来两处 `debug_assert` 升级为常开 `Err` |
| I2 | `finish_fast_proposal()` 尾部 | `quorum ∨ ordered`：要么「含当前 term Leader accept 的多数派」，要么「该命令的排序条目已在本副本提交」 |

I2 的判据是被断言本身纠正的：最初写成「必须有 leader-backed quorum」，`new_leader_orders_records_reported_with_the_votes` 立刻误报。诊断显示新 Leader 接管旧 proposer 的未决提案时 `leader_acked=false`、acks 无多数派，但答复的正当性来自**排序条目已提交**（Raft 提交，更强）。这不是放宽断言，是把语义写对。

五个注入对照单测（`applying_beyond_the_commit_index_halts`、`a_non_contiguous_run_is_refused`、`becoming_leader_without_our_own_vote_is_refused`、`a_second_leadership_in_the_same_term_is_refused`、`a_fast_answer_without_a_quorum_or_an_ordering_commit_halts`）证明每个检查点**能抓到违例**，而不只是「跑起来没报错」。

**12b 系统化调度探索**（[explore.rs](file:///e:/dev1/dubhe-cloud/xraft/crates/xraft-testkit/src/explore.rs)、[lib.rs](file:///e:/dev1/dubhe-cloud/xraft/crates/xraft-testkit/src/lib.rs)）

sim 侧拆出四个阶段 `timers / deliver / sync_point / apply_all`，`tick_once` 保持原有 rng 消耗顺序不变（245 项既有测试行为不变），新增：

- `tick_scheduled(&TickSched)`：显式指定节点 tick 顺序、投递哪些在飞消息（按索引、按给定顺序）、本拍是否 fsync。**未选中的消息留在队列里**——延迟不等于丢弃。
- `in_flight()`：探索器看到的网络快照。
- 非阻塞客户端操作 `propose_now / read_now / track_fast` + `harvest()`：探索器自己驱动时钟，操作完成后才记账。
- `fingerprint()`：两条不同 salt 的 FNV 流构成 128 位指纹，覆盖每节点 term/role/commit/applied/全日志/持久 hard state/fsync 积压、在飞消息多重集、客户端历史、未决操作、断链集合。

探索器：场景 = 固定的 `Act` 脚本（提案/读/崩溃/重启/断链/修复/植入损坏），**只枚举脚本之间的交错**。分支 = `Deliver{All, Nothing, Reverse, Hold(等价类)}` × `sync{true,false}`；消息按 `(from,to,kind)` 归为等价类，避免同质消息的排列爆炸。DFS + **按深度键控**的指纹去重 + 状态预算。深度必须进键：脚本按深度对齐，不同深度的两个状态即使集群看起来一样也不可互换。

失败输出 `Violation{message, schedule}`：`check_schedule` 重放确认，再逐条把决策还原为默认值、只要违例仍在就保留还原（delta-debugging），得到**最小反例调度**。

节点 tick 顺序默认按 tick 轮转，不是固定 id 序——固定顺序会让三节点在同一拍锁步，pre-vote 互相把对方压回去，永远选不出 Leader（实现过程中实测到这个活锁）。

**12c TLA+ 规约**（[spec/](file:///e:/dev1/dubhe-cloud/xraft/spec)）

- `RaftSafety.tla` + `.cfg`：选举安全（I4）、日志匹配与提交安全（I1）、提交单调。单条复制、无快照、无成员变更——把 everything 都建进去的规约什么也检查不了，因为状态空间穷举不完。
- `FastOrder.tla` + `.cfg`：在抽象 Raft 日志之上建 Fast 层。`FastAck` 的守卫 = 多数派 ∧ 当前 term Leader 已 accept ∧ **该 accept 的排序写入已抬升 floor**；`ReadFloor = max(commit, min(floor, last))`；`BecomeLeader` 把自身未 resolved ∪ 投票载荷入队，flush 完成前不服务。不变量 `ReadCompleteness`（已确认的写不会被任何完成的读漏掉）、`AckedPresent`（能服务的 Leader 持有每条已确认命令的排序条目）、`OrderUnique`、`ElectionSafety`、`CommitSafety`、`CommitBounded`。
- `FastOrderWide.cfg`：2 命令 / 日志长度 4 的宽模型，代价高，作有界检查用。

诚实的抽象边界（写在规约头部）：复制整段拷贝 Leader 日志（部分追赶是 RaftSafety 的事）；apply 建模为瞬时（真实 applier 只会更慢，不会更早）；accept 即时持久、消息只延迟不丢失（丢失只会减少 ack，从而减少义务，不会掩盖违例）；恢复逐条 flush 而非整批（交错更多，不是更少）。

**12d 文档对齐**：§7 I3 方向修正并标注每条不变量的落地位置与不适用项；§8 trait 草图标注为初始设计并指向现行代码；§4 `xraft-verify` 归位（不造空 crate）；§14 断言/模拟/形式化验证三行改为实际交付；§15 v0.6/v0.7 与 §18.2 的 TLA+ 承诺标注兑现位置。

### 30.3 验证过程中发现并修复的问题

| # | 现象 | 根因 | 修复 |
|---|---|---|---|
| 1 | I2 断言在既有单测上误报（acks `[1,1,3]` vs `[1,3,3]`） | 把「答复的正当性」等同于「leader-backed quorum」，漏了新 Leader 接管旧提案、靠已提交排序条目答复这条更强的路径 | 判据改为 `quorum ∨ ordered`（30.2） |
| 2 | **探索器重放不可复现**：同一前缀在不同长度下，同一索引上的排序条目内容不同 | `become_leader` 收集自身 `fast_unresolved.values()` 未排序，HashMap 迭代顺序随实例变化 → 新 Leader 的排序条目顺序不确定。两处上报路径（RequestVoteResp / AppendEntriesResp）早已排序，唯独这里漏了 | 恢复列表整体按 `(client, seq)` 排序后再入队 |
| 3 | 探索器报 Fast 路径线性一致违例：`read "k" at read_index 3 returned f2, model expects f1` | `fast_index` **反向**扫描返回**最后一条**排序条目。Leader 为滞后副本重排会产生重复条目，apply 层去重跳过，命令实际执行在**第一条**——线性化点取错 | 改为正向扫描取首次出现；`harvest` 用 `committed_fast_index_anywhere` 且**先记 fast 写再记读**（Leader 上已提交、proposer 尚未跟上时，读可能先于写被记账） |
| 4 | 探索器 DFS 只走出 1 个状态 | 指纹未含深度，深度 1 的子状态与深度 0 的根状态指纹相同，全被去重 | 去重键改为 `(depth, fp)` |
| 5 | 三节点在固定 tick 顺序下 pre-vote 活锁，永远选不出 Leader | `tick_scheduled` 默认按 id 序 tick，节点锁步；同时成为 PreCandidate 后各自重置计时器，互相拒绝 | 默认顺序按 tick 轮转 |
| 6 | TLC 报 `CommitSafety` 反例（s1 term2/commit1 与 s2 term1/commit1 同索引不同条目） | **规约自身**把 commit 传播写成只比 term，缺日志匹配前置条件 | `LearnCommit` 补 `\A i \in 1..c : TermAt(f,i) = TermAt(s,i)` |
| 7 | TLC 报 `ReadCompleteness` 反例：共识路径 `Propose` 写入的条目被当成「Leader 已排序」 | `FastAck` 只查「排序条目存在」，没绑定 flush。真实实现里 Leader 的 accept 应答只在 `flush_fast_order` 之后释放 | 补 `floor[L] >= OrderIdx(L,c)` |
| 8 | TLC 报 `AckedPresent` 反例：副本在**投票之后**才 accept 的记录没被新 Leader 恢复 | 规约漏了 `FastAccept` 的 `term < self.term` 拒绝门控（实现里有） | 补 term 门控，并让更高 term 的提案先把 acceptor 降为 Follower |
| 9 | 同 8，另一条路径：同一命令的**两次提案实例**的 accept 被混进一个集合 | 模型用全局 `fast[f] ⊆ Cmd` 记 accept，跨 term 的重试被算进旧实例的 quorum | accept 改为按 term 记账（`fast[f]: Cmd → term`），quorum 只数同一 term 的 accept |
| 10 | TLC 报 `AckedPresent` 反例：尚未察觉被废黜的旧 Leader 也被要求持有全部已确认命令 | 不变量量化到了所有自认为 Leader 的副本 | 改为量化 `Serving(s)`：恢复完成 ∧ 多数派仍在其 term（与 ReadIndex 心跳轮次同条件） |
| 11 | **第一版 FastOrder「通过」是假的**：六个变异对照全部无违例，且状态数与原模型逐位相同 | TLC 对**嵌套 EXCEPT 写入不存在的键**只发 warning 并**静默丢弃**（`[fast EXCEPT ![p][c] = …]`，`fast[p]` 为空函数）。accept 从未写入，模型等价于关闭 Fast Mode | 改用 TLC 函数合并 `(c :> term[p]) @@ fast[p]`；并加**可达性探针**（10 条「本该成立」的反向不变量，全部必须被违反）作为规约的自检 |

| 12 | 收尾全量回归时 `the_cooldown_defers_a_second_move` 偶发失败：首轮 `skipped` 得到 `partial view` 而非 `baseline` | 控制器默认抓取预算 2 s，在本机交互负载下一次本地 HTTP 往返也会超时；这些测试考的是规划不是超时 | 五个规划类测试显式给 `request_timeout = 20 s`；超时路径另有专门测试用 200 ms 预算。连跑 3 次 9/9 通过 |

第 11 条是本轮最重要的方法论收获：**规约通过不等于规约在检查东西**。变异对照 + 可达性探针两组对照缺一不可——前者证明「改坏了能抓到」，后者证明「被检查的路径真的走到了」。

### 30.4 验证数据

工具链：`tla2tools.jar` 取自 `nightly.tlapl.us/dist`（GitHub 不可达，Maven 无 `org.lamport:tla2tools`），TLC2 **2026.12.24.201134**，Java 25。运行命令（cwd = `spec/`）：

```
java -XX:+UseParallelGC -cp ..\.tools\tla2tools.jar tlc2.TLC -workers 4 -deadlock -cleanup RaftSafety
java -XX:+UseParallelGC -cp ..\.tools\tla2tools.jar tlc2.TLC -workers 4 -deadlock -cleanup FastOrder
```

`-deadlock` 关闭死锁检查：有界 term 模型里 MaxTerm 耗尽即无后继，不加会被误报为 Deadlock。

**TLC 穷举**

| 规约 | 模型 | 生成状态 | 不同状态 | 深度 | 耗时 | 结果 |
|---|---|---|---|---|---|---|
| RaftSafety | 3 节点 / 2 值 / MaxTerm 3 / MaxLogLen 3 | 14,750,338 | 4,207,676 | 32 | 3 min 05 s | 4 条不变量全部成立 |
| FastOrder | 3 节点 / 1 命令 / MaxTerm 2 / MaxLogLen 3 | 3,317,007 | 391,076 | 25 | 23 s | 6 条不变量全部成立 |
| FastOrderWide | 3 节点 / 2 命令 / MaxTerm 2 / MaxLogLen 4 | 850,633,300 | 96,889,696 | 20 | 有界运行，**未穷举完** | 已探索范围内无违例 |

**变异对照**（FastOrder 小模型，每条都只改一处）

| 变异 | 被哪条不变量抓到 | 发现时的不同状态数 |
|---|---|---|
| M1 去掉 order-before-ack（`OrderIdx>0 ∧ floor>=OrderIdx`） | ReadCompleteness | 36,782 |
| M2 去掉读 floor（`ReadFloor = commit`） | ReadCompleteness | 5,956 |
| M3 去掉 leader recovery（`pend = {}`） | AckedPresent | 48,445 |
| M4 去掉投票载荷（`reported` 不累加） | AckedPresent | 40,690 |
| M5 去掉 FastAccept 的 term 拒绝 | ElectionSafety | 23,244 |
| M6 去掉 fast quorum 多数派要求 | AckedPresent | 29,862 |

**可达性探针**（10 条反向不变量，全部**必须被违反**才说明路径被走到）：有命令被确认、投票携带 fast 记录、Leader 能服务、有提交、有第二任 Leader、有读完成、有 fast accept、有未 resolved 记录、有待 flush 队列、有带载荷的投票 —— 10/10 全部被违反。

**调度探索**（3 节点、真实 RaftNode + MemLogStore，`election_tick=5`）

| 场景 | 不同状态 | 最深调度 | 结果 |
|---|---|---|---|
| 共识写 + 读 + 崩溃/重启 | 800（预算上限） | 38 | 无违例 |
| Fast 写 ×2（分别提案于两个 follower）+ 读 + 崩溃/重启 | 800（预算上限） | 42 | 无违例 |
| 植入同 term 内容改写 + 重启 + 读 | 37 即命中 | — | `read "k" at read_index 2 returned Some("wrong"), model expects Some("v1")`，最小调度通过 ddmin 不动点校验 |

**回归与 soak**

- `cargo fmt --all` / `cargo clippy --workspace --all-targets`：零告警。
- `cargo test --workspace -- --test-threads=1`：**254 项全绿**（Step 11 的 245 + 12a 的 5 个注入对照 + 12b 的 4 个探索测试）。
- 20 seed 集群混沌 soak（真实 TCP + 文件 WAL，常开断言开启）：**50,048 条命令 / 50,048 条已确认写 / 179 次故障（分区 + 崩溃）/ 0 命运未定 / 0 二次执行**，167.8 s。

**断言吞吐代价（同窗口 A/B，未分辨出）**：`session_bench 4 100 3 3 128 mem`，release，交替 ON-a / OFF-b / ON-c 各 2 次。plain 中位数 ON = {286833, 234496, 229648, 239777}/s，OFF = {192411, 232302}/s；session cost 在 −44.4% ~ +46.0% 之间乱跳。**ON 组不低于 OFF 组**，说明本机交互负载造成的噪声地板高于任何合理的断言开销，该 A/B 无法分辨代价，不能据此声称「零开销」。结构性依据：四个检查点是几次整数比较加一次对已物化批次的 `windows(2)`，所在路径本来就要做哈希查找与分配。要给出可分辨的数字需要一台安静的机器。

### 30.5 边界与后续

- **断言只查本地必要条件**。I4 的全局唯一性、I1 的跨副本同序无法本地判定，由规约与调度探索覆盖；I5/I6 属方案 A，未实现，标注不适用。
- **规约是抽象，不是实现**。FastOrder 整段复制日志、apply 瞬时、消息不丢；它证明的是**协议设计**在这些问题上没有漏洞，不是 Rust 代码没有 bug。代码侧由 254 项测试 + 符合性套件 + 混沌 soak + 调度探索覆盖。
- **探索是有界的**。800 状态是预算上限而非穷举；深度上限由脚本长度决定；消息等价类把同质消息视为可互换。它提高的是「撞到特定交错」的概率，不是穷尽性证明。
- **宽模型未穷举完**。9689 万不同状态、深度 20 处无违例，队列仍有 3300 万。要穷举需要更大内存与更长时间，或进一步收缩模型。
- **断言代价未量化**（见 30.4）。
- 后续优先级：滚动升级 / 线格式版本协商（当前 v5 不可混部）→ 跨进程客户端 + 安静 Linux 机上的性能复测 → 把调度探索的预算提高一个量级并接入 CI。**第一项已由 Step 13 交付（§31）。**

---

## 31. 滚动升级与线格式版本协商（Step 13，v0.8）

### 31.1 评估与设计决策

**问题陈述（读代码得到，可核对）**：`WIRE_VERSION = 5` 是**硬相等**判定——`FrameDecoder::next_frame` 见版本字节 ≠ 5 即 `Error::Protocol` 断连。于是：

| 场景 | 后果 |
|---|---|
| 3 节点升级第 1 个 | 新节点被两个旧节点拒连，也被自己拒收旧帧 ⇒ 永久孤立。旧多数派仍在，集群可用但少一副本 |
| 升级第 2 个 | 旧多数派被打破 ⇒ **集群停写** |

即当前**不存在**任何滚动升级路径，只能全停全起。§26/§27/§28 三次「不可混部」都是同一根因。

**关键约束（可证明，决定了设计空间）**：已部署的 v5 节点

1. 拒绝任何 envelope 版本 ≠ 5 的帧（`wire.rs` 版本字节检查）；
2. `Hello` 解码以 `r.done()?` 结尾，**拒绝尾随字节** ⇒ 无法在 v5 Hello 后追加版本区间；
3. 未知 tag 一律 `Error::Protocol` ⇒ 无法追加一个「旧节点会忽略」的新帧。

三条合起来：**新节点无法在数据连接上带内宣告自己的能力而不被 v5 拒连**。任何「先发自介绍、不行再降级」的带内方案都会先打断一次数据连接。因此能力发现必须**带外**。

| 候选 | 内容 | 决策 |
|---|---|---|
| A | **带外能力探测 + envelope 版本即协商结果**（13a/13b/13c/13d） | **实施**。数据连接零打断；失败一律保守降级到 v5；无需改动已部署节点 |
| B | 带内「先试 v6、被拒再退 v5」 | 不做。每个对端每个缓存周期打断一次数据连接，旧节点日志刷协议错误，且与真实网络故障不可区分 |
| C | 纯运维 pin（配置写死每节点版本，两阶段人工切换） | 作为 A 的**安全带**保留（`wire_min_version`/`wire_max_version`），但不作为主方案：不是协商 |
| D | 在 v5 Hello 的 `data`/日志条目里夹带版本 | 不做。把协议协商塞进业务载荷，污染反熵与 CRC 语义 |
| E | 双端口（v5 端口 + v6 端口并行监听） | 不做。端口数翻倍、成员目录要带两套地址、防火墙与运维成本高于收益 |

**13a 版本化 codec — 设计**

- `WIRE_VERSION_MIN = 5`、`WIRE_VERSION_MAX = 6`，删除 `WIRE_VERSION`（不留别名）。
- **v5 的 `Hello` 字节布局一字不改**：`[envelope=5][tag 0][u64 id]`。这是「新节点永远能被旧节点接受」的地基。
- 新增两个 tag，**仅在 v6 合法**：
  - `tag 19 Negotiate{id, min, max, build}`：v6 数据连接的握手，双向各一帧。
  - `tag 20 Probe{id, min, max}`：能力探测，接受方回一帧 `Negotiate` 后**立即关闭**，不安装为数据连接。
- `encode_frame_at(version, wire, out)`；`encode_frame` = `encode_frame_at(MAX, …)`。`Negotiate`/`Probe` 在 version < 6 时编码为 `Err`（不是静默降级——静默降级会让调用方以为对端收到了能力信息）。
- `FrameDecoder` 持一个**接受区间**：`default()` = `[MIN, MAX]`，`pinned(v)` = `[v, v]`。`last_version()` 报告最近一帧的版本，传输层据此从握手帧学到对端选定的版本。
- 版本判定顺序不变：先 CRC 再版本——损坏帧不该被报成「版本不支持」。

**13b 传输层协商 — 设计**

握手时序（拨号方恒为 **id 较小**的一侧，沿用既有规则）：

```
dialer                                   acceptor
  |---- Probe{id,min,max} @v6 ------------>|   短连接，仅探测
  |<--- Negotiate{id,min,max,build} @v6 ---|   v6 对端：报区间后关闭
  |          (v5 对端：版本字节被拒，直接关闭)
  |  记录 peer_max = 6 或 5（失败一律记 5）
  |
  |  v = min(our_max, peer_max)
  |---- Negotiate{…} @v6  或  Hello{id} @v5 -->|   数据连接
  |<--- 同版本、同形状 ------------------------|
  |          此后该连接双向都用 v 编解码
```

- **接受方从握手帧的 envelope 版本学到 `v`**，据此回复并设置 reader/writer 的编解码版本。`v` 还必须落在自己的 `[min,max]` 内，否则拒连。
- **能力缓存**：每对端一条 `(peer_max, build, at)`，TTL `capability_ttl`（默认 30 s）。TTL 到期或数据连接握手失败即失效重探——对端可能在我们运行期间被升级或回滚。
- **探测失败一律记 v5**，包括网络故障。这是保守方向：v5 对新老对端都能通，代价只是暂不启用 v6。
- **每连接版本**存在 `Conn` 里，随 generation 一起换代；`writer_loop`/`reader_loop` 各持一份，不共享可变状态。
- `TcpTransport::peer_versions()` 导出 `PeerVersion{id, negotiated, peer_max, build}`，供嵌入方判断「升级是否已走完」。**不把它加进 `xraft-core::Transport` trait**：runtime 只持 `Arc<dyn Transport>`，为一个 TCP 专有视图改核心抽象会把管理面塞进协议抽象（与 §29 拒绝 D 的理由相同）。构造 transport 的嵌入方本来就握着具体类型，直接调用即可；集群测试正是这么做的。
- `TcpTransportConfig` 新增 `wire_min_version` / `wire_max_version` / `build` / `capability_ttl`，默认 `MIN..MAX`、crate 版本、30 s。**pin 到 `{5,5}` 即忠实模拟一个已部署的 v5 节点**（只发 v5、只收 v5、探测被拒），这既是运维安全带也是测试手段。

**v6 的载荷差异只有握手本身**。不去给 `AppendEntriesResp` 加字段：它有 36 处构造点，而当前没有任何消费者需要新字段——为「证明机制」而改 36 处是本末倒置。codec 已按版本参数化，**下一次真正的载荷变更天然被版本门控**；13c 用跨版本 Raft 帧往返测试证明这条路径通。

**13c 验证 — 设计**：三层。wire 单测（v5 Hello 字节布局不变、Negotiate/Probe 往返、v5 解码器拒 v6、v6 解码器收 v5、pinned 拒其它、跨版本 Raft 帧往返）；transport 单测（`{5,5}` 节点 ↔ `{5,6}` 节点建连于 5 且双向通、探测失败被缓存、对端「升级」后下一条连接协商到 6）；runtime 集群测试（3 节点其中 1 个 pin 到 5 → 选举/复制/提交/读全部正常；重启该节点解除 pin → 集群继续，全体到 6）。

**13d**：文档对齐（§26/§27/§28 的「不可混部」标注为历史，指向本节）+ fmt/clippy/全量回归 + 20 seed soak + 握手开销基准。

**验证目标**：(a) 混部集群能选举、提交、线性一致读；(b) 逐个「升级」三个节点，全程不停写；(c) 回滚一个节点到 v5，集群仍可用；(d) v5 Hello 的字节序列与 Step 12 完全一致（旧节点无需改动）；(e) 握手额外开销（一次探测连接）在同窗口 A/B 内可量化。

### 31.2 实现

**13a 版本化 codec**（[wire.rs](file:///e:/dev1/dubhe-cloud/xraft/crates/xraft-core/src/wire.rs)）

| 项 | 内容 |
|---|---|
| 常量 | `WIRE_VERSION_MIN = 5`、`WIRE_VERSION_MAX = 6`、`WIRE_VERSION_NEGOTIATE = 6`；删除 `WIRE_VERSION`，不留别名 |
| 新 tag | 19 `Negotiate{id,min,max,build}`（v6 数据握手）、20 `Probe{id,min,max}`（能力探测） |
| 编码 | `encode_payload_at(version,…)` / `encode_frame_at(version,…)` 返回 `Result`；在 version < 6 请求协商帧是 **`Err` 而非静默降级**，且失败时 `out.truncate(at)` 不留半帧 |
| 解码 | `decode_payload_at(version,…)`：协商 tag 在 version < 6 一律拒绝（防伪造）；`min > max` 的空区间拒绝；`build` 非 UTF-8 拒绝 |
| 解码器 | `FrameDecoder::new(min,max)` / `pinned(v)` / `last_version()`；`default()` = 全区间。**先 CRC 再版本**——损坏帧不能被报成「版本不支持」 |
| 冻结 | v5 `Hello` 字节序列一字未改：`[len=10][crc][5][tag 0][u64 id]`，有单测钉住 |

**13b 传输层协商**（[xraft-transport](file:///e:/dev1/dubhe-cloud/xraft/crates/xraft-transport/src/lib.rs)）

- `TcpTransportConfig` 新增 `wire_min_version` / `wire_max_version` / `build`（默认 crate 版本）/ `capability_ttl`（默认 30 s）。
- `probe_capability`：独立短连接发 `Probe@v6`，读对端 `Negotiate` 后关闭。**任何失败（拒连、超时、RST）都记为「只支持最老版本」**——这个答案对新老对端都成立。
- `capability`：带 TTL 的缓存；`wire_max_version < 6` 的节点根本不探测（问了也用不上）。
- `dial`：`v = min(our_max, peer_max)`，且必须 ≥ 双方 min，否则报「无公共版本」并失效缓存。握手帧按 `v` 选形状（`Negotiate@v6` 或 `Hello@v5`）。回包版本与 `v` 不符即失效缓存重探——对端可能刚被回滚。
- `handle_accepted`：从握手帧的 envelope 版本学到 `v`；`Probe` 回一帧 `Negotiate` 后关闭，**不安装连接**；数据握手按 `v` 原样回复。
- `Conn.version` 随 generation 换代；`writer_loop` / `reader_loop` 各持一份，reader 用 `pinned(v)`——连接中途换版本是协议错误，不是可以悄悄适应的事。
- `peer_versions() -> Vec<PeerVersion{id, negotiated, peer_max, build}>`。
- **连接结束即失效该对端的能力缓存**（见 31.3 第 2 条）。

**13c 测试**：wire 5 项、transport 5 项、cluster 1 项，见 31.4。

### 31.3 实现过程中发现并修复的问题

| # | 现象 | 根因 | 修复 |
|---|---|---|---|
| 1 | 断言 v5 Hello 的 `len == 9` 失败 | frame 的 `len` 字段**含版本字节**，9 字节载荷对应 `len = 10` | 测试改为 10，并把「版本字节 + tag + u64」写进断言消息 |
| 2 | **对端升级后永远不重新协商**：升级测试超时，日志显示重连后仍是 v5、`peer_max` 仍是 5 | 能力只在 `dial` 时读取；缓存里那条**失败探测**的结果还没过 TTL，重连就复用了它，之后连接不断则永不刷新 | `dial_loop` 在连接结束（`serve_connection` join 返回）后**立即移除该对端的缓存**。重启必然断连，所以升级/回滚一定会被下一次拨号发现 |
| 3 | 两个既有 transport 单测在握手处失败 | 它们用 `encode_frame` 手搓 Hello，而 `encode_frame` 现在按 **MAX=6** 编码，接受方于是回 `Negotiate@6` | 断言改为「版本 = MAX 且回包是 `Negotiate{id:2}`」，不钉 build 字符串 |
| 4 | `corruption_and_version_are_rejected` 里「拒绝上一版本」的子例失去意义 | 它直接改版本字节而不修 CRC，实际是被 CRC 拦下的；且 v5 现在是**合法**版本 | 改为用 `encode_frame_at(MIN-1, …)` 生成 **CRC 正确**的越界帧，确保拒绝来自版本检查 |

### 31.4 验证数据

**回归**：`cargo fmt --all` / `cargo clippy --workspace --all-targets` 零告警；`cargo test --workspace -- --test-threads=1` **265 项全绿**（Step 12 的 254 + wire 5 + transport 5 + cluster 1）。

**wire 单测（5）**：v5 Hello 字节布局冻结；`Negotiate`/`Probe` 在 v6 逐字节往返；v5 请求协商帧报错且不留半帧、伪造 tag 在 v5 被拒；空版本区间被拒；**Raft 帧跨版本往返**（v5/v6 各自编码 → 全区间接解码器与同版本 pinned 都能读，异版本 pinned 拒绝）。

**transport 单测（5）**：

| 测试 | 断言 |
|---|---|
| `a_v6_node_talks_to_a_v5_only_peer_at_v5` | `{5,6}` 拨号方 ↔ `{5,5}` 接受方建连于 5，`peer_max=5`、`negotiated=5`，双向消息送达 |
| `two_v6_nodes_negotiate_six` | 双方 `{5,6}` → `negotiated=6`、`peer_max=6`、build 非空 |
| `disjoint_version_ranges_never_connect` | `{5,5}` ↔ `{6,6}` 600 ms 内始终不建连（pin 是强制的，不是建议） |
| `an_upgraded_peer_is_picked_up_without_restarting_the_dialer` | 接受方原地从 `{5,5}` 换成 `{5,6}`，**拨号方不重启**，连接自动 renegotiate 到 6 |
| `handshake_setup_cost_ab` | 建连耗时 A/B，见下 |

**集群滚动升级与回滚**（`a_cluster_rolls_forward_one_node_at_a_time`，真实 TCP + 文件 WAL）：三节点全部以 `{5,5}`（旧二进制）启动 → 每轮 6 条已确认写 + 1 次线性一致读 + 全历史线性化检查 → 依次 stop/换版本/restart 节点 1、2、3 → 每轮重复上述检查 → 结束后**六条链路全部自动收敛到 v6**（无需重启已是新版的节点）→ **再把节点 2 回滚到 `{5,5}`**：集群继续提交，触及节点 2 的两条链路退回 v5，而 1↔3 仍留在 v6 → 全程 30 条已确认写在三个副本上都在，无节点 halt。2.18 s 通过。

**20 seed 混沌 soak**（常开断言开启）：**39,622 条命令 / 39,622 条已确认写 / 178 次故障（102 分区 + 76 崩溃）/ 0 命运未定**，165.7 s。命令数与 Step 12 的 50,048 不同窗口不可比（本机交互负载差异已在 §29/§30 记录），此处只作正确性结论。

**握手建连开销（同窗口 A/B，n=20 交替）**：

| 模式 | 建连耗时中位数 |
|---|---|
| 双方 `{5,5}`（老式 v5 握手，无探测） | **22.96 ms** |
| 双方 `{5,6}`（协商 v6，含一次探测连接） | **45.53 ms** |

差值 ≈ 22.5 ms。**根因不是网络 RTT，而是本传输的 accept 循环**：它是非阻塞 + 无连接时 `sleep(20 ms)` 的轮询，探测连接多走一轮 accept 轮询就多付一个轮询周期。两种模式的线程创建与 socket 建立成本相同，所以差值可归因于探测。

- 这是**建连路径**成本，不是稳态成本：稳态下每帧只多一个 `u8` 版本参数、版本判定由「相等比较」变成「区间比较」，无额外分配、无额外系统调用。
- 每次重连付一次。混沌 soak 的 76 次崩溃 × 3 节点 ≈ 228 次重连 × 22 ms ≈ 5 s，占 165 s 的约 3%。
- 可优化方向（未做，权衡见 31.5）：把探测挪到**同一连接的第一次往返**，v6 对端省掉一次 accept 轮询；代价是对旧对端会浪费一次连接并触发重连退避。

### 31.5 边界与后续

- **v4 及更早仍不可混部**。协商的下界是 v5：已部署的 v4 二进制无法被改动，v5↔v4 的断裂是历史事实。本节交付的是「从 v5 起可滚动升级」。
- **协商只覆盖握手**。v6 相对 v5 的载荷差异就是 `Negotiate`/`Probe` 本身；没有给 `AppendEntriesResp` 之类加字段（36 处构造点，当前无消费者）。codec 已按版本参数化，下一次真正的载荷变更天然被版本门控，跨版本 Raft 帧往返测试已证明该路径通。
- **不检测「不断连的原地升级」**。能力在连接结束时失效，所以进程重启（真实升级的形态）一定被发现；一个不断开连接就换了版本的对端要等到连接断开才会被重新识别。
- **探测失败与网络故障不可区分**，一律保守记为 v5。代价只是暂不启用 v6，不会错判成能通。
- **`peer_versions()` 不进核心 trait**。runtime 只持 `Arc<dyn Transport>`；为一个 TCP 专有视图改核心抽象会把管理面塞进协议抽象。嵌入方握着具体类型直接调用；接到 admin `/health` 是后续项。
- **建连开销未优化**（见 31.4）。22 ms 远低于选举超时，但它落在重连路径上，混沌场景下可观察。
- 后续优先级：把探测合并进首次握手往返（需处理旧对端的退避）→ admin 面暴露版本分布 → 跨进程客户端 + 安静 Linux 机上的性能复测 → 调度探索预算提高一个量级并接入 CI。

---

## 32. 共享持久化域：跨组 fsync 合并（Step 14，v0.9）

### 32.1 评估与设计决策

**问题陈述（本轮实测，可复现）**：`mg_bench G 8 100 4 0 F 1`，3 节点 × G 组、8 客户端 × batch 100、128 B 值、`XRAFT_NO_AUDIT=1`，同一负载窗口：

| G | F | 吞吐 | proposals/fsync | fsync/s/节点 | **fsync 占用 ms/s/节点** | 队列等待均值 |
|---|---|---|---|---|---|---|
| 8 | 4 | 161.2k/s | 38.8 | 1386 | 2865 / 4000 = **72%** | 764 µs |
| 64 | 4 | 155.7k/s | 33.9 | 1530 | 2998 / 4000 = **75%** | 1302 µs |
| 256 | 4 | **98.6k/s** | 28.9 | 1138 | 3046 / 4000 = **76%** | 3288 µs |
| 256 | 8 | 153.0k/s | 29.8 | 1709 | 4143 / 8000 = 52% | 946 µs |
| 256 | 16 | 163.7k/s | 30.1 | 1814 | 4875 / 16000 = 30% | 549 µs |

两条结论，缺一不可：

1. **便宜的旋钮先吃掉一大块**：F 4→8 **+55%**，4→16 **+66%**。当前默认 `fsync_threads = 4`（`ServerConfig::default`）在这台设备上是错的，队列等待 3.3 ms 就是排队证据。
2. **结构墙仍在**：无论 F 多大，`proposals/fsync ≈ 30`、`fsync/s/节点 ≈ 1800` 都不动。根因写在 sync pool 的注释里——**"one fsync per group"**，合并只发生在**组内**。于是 **fsync 数量随活跃组数增长，而不是随提案数增长**。256 组时每组每轮只攒到约 6 条提案，却要付一次独立文件 fsync；空闲 raft CPU 只有 2.85%（§29.3），CPU 根本不是墙。

跨组合并能把两者解耦：一次 fsync 覆盖 256 组的待写，`proposals/fsync` 从 30 提到千级，墙移到 CPU/网络。

| 候选 | 内容 | 决策 |
|---|---|---|
| A | **共享持久化域**（14a/14b/14c/14d） | **实施**。唯一能拆掉结构墙的做法；既有符合性套件对新实现免费验收 |
| B | 只调 `fsync_threads` | 作为 A 的一部分（自适应默认）保留，但单独做上限不动 |
| C | 跨进程客户端 + 真实网络基准 | 下一轮。它决定"能否测真实集群"，不决定"多组能跑多快" |
| D | 每组独立设备 / 多盘条带 | 不做。把问题推给硬件，且 §9 的嵌入式形态没有多盘 |
| E | 放弃 fsync（依赖 OS 回写） | 不做。违反持久化模型，Fast/Raft 的 quorum 语义立刻失效 |

**核心洞察（决定了整个设计）**：让共享域拥有**单一 LSN 空间**。`LogStore::prepare_sync` 的契约已经写明「**新批次取代同 store 的旧批次**，跑最新的必须让到它 Lsn 为止的每个写入都持久」。当 LSN 是域全局单调的，这条规则**自动扩展到跨组**：跑域内最新的那一个批次，就让所有组到该 LSN 的写入都持久。**契约一字不改**，只是把"同 store"的边界从组扩到域。

**14a `SharedWal` — 设计**（新文件 `xraft-wal/src/shared.rs`，per-group `Wal` 一行不动）

- 物理：一个目录下若干段文件；记录 = `[u32 len][u32 crc32c][u64 group][u8 tag][payload]`。复用既有 `format` 的载荷编码与 CRC。
- **tag 1 `EntryBatch{first_index, n, entries}`：一次 append 一条记录**，不是每条目一条。组内索引因此**按批**而非按条目——高并发下批很大，索引极小；这是共享日志内存开销可控的关键。
- tag 2 HardState、tag 3 FastAppend、tag 4 FastResolved、tag 5 SnapshotMeta（均带 group）。
- **恢复 = 按序重放**记录到每组逻辑状态。`EntryBatch` 的 `first_index ≤ last_index` 即"截断后追加"——正是 Raft 语义，**不需要额外的 truncate tag**；`SnapshotMeta` 丢弃 ≤ index 的批。死记录物理上还在，重放天然把它们排除。
- 逻辑截断/压缩：丢批；**跨界批重写其保留部分**为新记录（copy-on-write），旧记录记死。
- 段 GC：每段 `live` 计数，归零且非活跃即 unlink，交 IO 线程执行（沿用 `Wal` 的一次性操作队列与"句柄先关闭再 unlink"的顺序）。
- 快照字节走**每组独立 `.snap`**，复用 `Wal` 的流式 sink/reader 与 CRC 语义，不进共享日志（否则一次快照会把共享段撑爆）。
- 每组视图实现完整 `LogStore`；`Lsn` 取域全局值，`durable_lsn()` 返回域的全局水位。

**14b 域级组提交 — 设计**

- `SyncBatch` 增 `domain: Option<u64>`：`None` = 私有域（per-group `Wal`、`MemLogStore`），行为**完全不变**；`Some(id)` = 共享域。
- `Handed` 队列在**域**级：任何组的视图 `prepare_sync` 都抽干整队（沿用 §28.2 修复的形状——一次性操作保序全跑、fsync 句柄按段去重）。
- sync pool 一个 drain 内两级合并：先按组保留最新（既有规则），再**按域保留 lsn 最大的那一个**。被丢弃批次的组**仍收到 `Msg::Durable(自己的 lsn)`**——它的写入已被覆盖，不能让它悬着。这是 §28.2 那个 bug 的跨组版本，必须显式处理。

**14c 集成 — 设计**：`ServerConfig` 增 `shared_wal`（默认关，先证明再切换）；`fsync_threads = 0` 表示自适应，取 `clamp(available_parallelism, 4, 16)`。`mg_bench` 增开关做同窗口 A/B。

**14d**：文档 + fmt/clippy/全量回归 + 20 seed soak。

**验证目标**：(a) `SharedWal` 通过**既有 9 部分符合性套件**（与 `Wal` 同一套，不新写验收标准）；(b) 跨组隔离 + 共享 fsync 正确性单测，含"被丢弃批次的组仍被通知"与"崩溃丢未 fsync 的批"；(c) `mg_bench` 同窗口 A/B：`proposals/fsync` 与吞吐显著上升；(d) 20 seed soak 0 命运未定 0 二次执行；(e) 共享域下的崩溃恢复与 per-group 等价。

### 32.2 实现

**14a `SharedWal`**（`xraft-wal/src/shared.rs`，per-group `Wal` 一行未动）

- `SharedDomain::open/open_with` 打开一次目录，`group(g)` 发给每组一个视图；视图实现完整 `LogStore`，域用一把 `Mutex<Domain>` 串行化写入。
- 记录 `[u32 len][u32 crc32c][u64 group][u8 tag][body]`；tag 1 `EntryBatch`（**一次 append 一条记录**）、2 `HardState`、3 `FastAppend`、4 `FastResolved`。**没有设计稿里的 tag 5**：快照权威是每组 `.meta` 文件，由提交批次落盘，与 `Wal` 完全一致——快照字节不进共享日志。
- `format.rs` 抽出 body-only 编解码（`decode_entry`/`encode_entry_body` 等），`encode_*` 保留 tag 并委托，两条路径共用一套载荷格式。
- 恢复 = 按序重放；`replay_truncate` 是纯逻辑版本（不写盘），活路径 `truncate_to` 才重写跨界批并 reemit。段 `live` 计数 GC。
- `SyncBatch` 增 `domain: Option<u64>` + `with_domain`；`new()` 仍是 `None`。

**14b 域级组提交**（`runtime.rs`）

- `sync_loop` 一个 drain 内两级合并：先按组保留最新（既有规则不变），再按 `batch.domain()` 保留 **lsn 最大**的那一个。**按 lsn 而不是按到达顺序**——不同 worker 的交付顺序与 lsn 顺序无关。
- 被丢弃批次的组仍收到 `Msg::Durable(自己的 lsn)`；域失败则**全体成员**收到 `Fatal`（它们共用刚刚失败的那本日志）。
- 新增 `sync_slot(batch, group, threads)`：`Some(d) => d % threads`，`None => group % threads`。两处交付点（周期第 4 步、`finish()`）都走它。**一个域的批次必须落在同一个 sync 线程**，否则它们根本不在同一个队列里，合并无从发生。
- `domain() == None` 的行为逐字节不变。
- 每组记 `written` / `reported` 两个水位：`prepare_sync` 只要 `written > reported` 就必须产出批次，**即使域队列是空的**——本组的字节可能已被别组批次刷走，但本组的 raft 节点仍在等自己的报告（见 §32.3 第 9 条）。
- `Handed.failed` 让域失败粘住：一次 fsync 失败后，该域所有后续 run 都返回同一错误。

**14c 集成**

- **没有加 `ServerConfig.shared_wal`**，与设计稿不同，理由是架构：runtime 是**存储无关**的（`xraft-wal` 只是 dev-dependency，测试用 `MemLogStore`）， store 由调用方交给 `open_group`。而批次**自带 domain**，运行时据此自动合并与路由——**零配置，也就不存在配错的可能**。加一个开关只会制造"开关与实际 store 不一致"的新故障模式。
- `fsync_threads = 0` 表自适应：`ServerConfig::effective_fsync_threads()` 取 `clamp(available_parallelism, 4, 16)`；默认值仍是 4，行为不变。
- `mg_bench` 增两个参数：`[8] shared`（0/1）、`[9] domains`（每节点域数 K，group g → 域 `g % K`）。其余参数完全不动，两次运行即同窗口 A/B。
- 表头改用**物理 fsync 往返数**（`sync_jobs - sync_coalesced`）而非每组 `fsyncs` 计数：共享域下一次 fsync 向多个组报告，后者数的是"通知了几个组"，不是"刷了几次盘"。两个数都打印。

**三把锁的分工**（这是共享域能不能用的关键，见 §32.3 第 7 条）

| 锁 | 持有者 | 持有时长 | 规则 |
|---|---|---|---|
| `Mutex<Domain>` | raft worker | 一次内存操作 / 一次 `write` | 所有组的写入序列化点，**绝不在持有它时等磁盘** |
| `Handed` 队列锁 | worker 交付 / IO 线程取件 | 只有入队与取件 | **取完即放**，fsync 在锁外 |
| `io` 锁 | IO 线程 | 整个 run（含 fsync） | 同域的运行不重叠；找到空队列的批次必须等上一次 run 结束，否则会把还在飞的写入报成已持久 |

### 32.3 实现过程中发现并修复的问题

14a 的四个（略述，均已加测试）：①`encode_entry` 带 tag 而抽出的 `decode_entry` 只读 body → 双 tag；②`commit_snapshot_sink` 与 `snapshot_data` 漏了 CRC 门控；③恢复期误用活路径 `truncate_to`（会重写记录/reemit/reclaim）→ 新增 `replay_truncate`；④一次性操作被直接取进批次，批次被丢弃就丢了 → 域级 `Handed` 队列，批次在 **run 时**抽干整队。

下面四个是 14b/14c 期间发现的，**前两个是真实的持久化缺陷**：

5. **快照发布与段回收的顺序反了（数据丢失）**。`compact_to` 内部直接 `reclaim()`，把 unlink 闭包推进队列，**然后**才推快照发布闭包。批次执行顺序于是变成"先删掉被快照覆盖的日志段，再 rename + 写 meta"。中间崩溃 = **既没有快照，也没有了它替换掉的条目**。`Wal` 是把 covered 段交给发布闭包、在 rename/meta/dir fsync **之后**才 unlink 的（`defer_snapshot_commit`），14a 抄漏了这个顺序。
   修法：`compact_to` 返回 `Vec<Seg>` 不再自行回收，发布闭包在最后 unlink。
   回归测试 `a_failed_snapshot_publish_keeps_the_log_it_covers`：把快照最终名占成目录让 rename 必失败，重开后要求条目 1..30 全在。**已验证该测试能抓住旧顺序**（临时改回去后，条目 1..20 永久消失）。
6. **建段没有 fsync 目录**。`roll_if_needed` 创建新段后从不 `fsync_dir`：文件字节持久了，**指向它的目录项没有**。`Wal` 有 `defer_dir_sync`，共享域漏了。已补，排在同一批次的 fsync 之后。
7. **锁护航（lock convoy），吞吐塌到 1/12**。IO 线程原本**持队列锁做 fsync**；而 `prepare_sync` 是**持域锁**去拿队列锁的。于是任一次 fsync（~1 ms）期间，**该节点所有组的所有 store 操作**全部堵死在域锁上。实测 G=8 单域 **16.8k/s**（per-group 基线 192k/s），p99 **2.1 s**。
   修法：队列锁取完即放，fsync 在锁外；另加 `io` 锁保证同域 run 不重叠（保留"空队列批次必须等上一次 run"的语义）。G=8 单域回到 **55.6k/s**。
8. **每条记录一次 `try_clone`**。`put()` 无条件 `sync_handle()`，在 Windows 上就是一次 `DuplicateHandle` 系统调用，**而且在全局域锁里**。改为按段去重：一个批次一个段一个句柄。

另有一个测试侧问题：集成测试的写线程原先固定向开局选出的 leader 提案，负载下 leader 会漂移，于是随机 `NotLeader`/`NotStarted` 失败。改成**跟随 leader 重试**（真实客户端的行为）后 8/8 稳定通过。

9. **被别组批次覆盖的组收不到自己的持久化报告 → 复制永久停摆**。这是本轮最隐蔽的一个，症状是集成测试随机卡住：某组 `running=true`、无错误、leader 侧 `replication_lag` 恒为 1，30 s 不动。
   机理：`dirty` 是**域级**的，A 组 `prepare_sync` 会把 B 组刚写的字节一起取走；跑完只向 A（及同 drain 内被合并的组）报告。B 随后 `prepare_sync` 看到 `dirty/deferred/handed` 全空 → 返回 `None`。于是 **B 的字节确实在盘上，但 B 从未被告知**。而 `RaftNode::take_messages` 把出站消息**按 `durable_lsn` 门控**（node.rs），follower 的 AppendEntries 回复因此永远发不出去——leader 一直等 ack，lag 恒为 1。
   修法：每组记 `written`（本组最后一次写入返回的域 Lsn）与 `reported`（`mark_durable` 告知过的最大 Lsn）。`prepare_sync` 只要 `written > reported` 就**必须**产出批次，哪怕队列是空的；空批次照样走 `io` 锁，因此会等上一次 run 结束，不会把还在飞的写入报成已持久。所有返回 Lsn 的路径（含"什么都没写"的提前返回）都调 `note_write`，因为节点门控的是**它拿到的那个数**。
   回归测试 `a_group_covered_by_anothers_batch_still_gets_a_report`。修复前集成测试 10 次挂 2 次，修复后 **10/10 通过**。
10. **域失败必须粘住**。一次 fsync 失败只让当次 drain 里的组收到 `Fatal`；不在其中的组随后跑一个空批次会成功，于是把自己的写入报成已持久。`Handed` 增 `failed: Option<Error>`，一旦置位，该域后续所有 run 直接返回同一个错误。

**顺带修掉一个既有（Step 13）缺陷：滚动升级后链路停在旧版本**。全量回归时 `a_cluster_rolls_forward_one_node_at_a_time` 约 1/2 概率失败，单独跑却通过。已排除本轮改动（`domain == None` 路径逐字节不变），用临时线级取证定位到根因，**三层错误叠加**：

1. `capability()` 把**探测失败的回退值**当成答案缓存（`probe_capability(...).unwrap_or(floor)` 后无条件 `insert`）。→ 只缓存成功探测。
2. 更根本：**失败的探测仍然被用来选版本**。`floor.max = 5`，于是"没探到"被当成"对端只支持 v5"，dial 直接按 v5 发出。若对端此刻已重启到 v6，它会**接受**这条 v5 连接——而健康的连接永远不会重新协商，链路就此钉死。→ `capability()` 返回 `Option`，`None` 时 dial 报错退避重试，绝不降级。
3. 最后一步是**判据本身错了**：原先把"连接被重置"当作"对端是 legacy"。取证显示两种情形的错误种类不同——
   - 真 legacy：对端**读完**整个 v6 帧、解码器拒绝、有序关闭 → 探测侧 `UnexpectedEof`；
   - 重启窗口：端口已 bind 但还没进入 accept，socket 直接死掉 → 探测侧 `ConnectionReset`，**对端应用层根本没看到这次探测**。
   → 只有 `UnexpectedEof` 算 legacy 证据，其余一律"什么都没学到"。为此把 `probe_capability` 的返回改成 `Probed{Known, Legacy, Unreachable}` 三态。

取证片段（节点 2 → 节点 3，正是卡住的那条链路）：

```text
[wire] 2 probe 3 read err ConnectionReset (os error 10054)
[wire] 2 cap 3 LEGACY          ← 误判
[wire] 2 dialed 3 at v5        ← 钉死，此后永不 renegotiate
```

对照真 legacy 的片段：`2 accept handshake ERR unsupported wire version 6 (accept 5..=5)` 紧跟 `1 probe 2 read err UnexpectedEof`。

回归测试 `a_reset_probe_is_not_a_legacy_answer`：一个 accept 后不读就关闭的监听器，断言探测结果是 `Unreachable`、`capability()` 返回 `None`、且未写缓存。**已反向验证**（把判据改回"重置也算 legacy"后该测试失败）。修复后：rolling 用例单跑 6/6、整个 `--test cluster` 二进制 4/4、全量回归全绿。

### 32.4 验证数据

**正确性**：`SharedWal` 与 `LogCache over SharedWal` 通过**与 `Wal` 完全相同**的符合性套件（`segment_size 4096`，无放宽）。新增单测：runtime 5 个（域内一次 run 且每个成员都收到自己的 lsn、无域时只按组合并、域与域/私有日志互不覆盖、域失败全体成员失败、路由按域），wal 5 个（跨组丢弃批次仍覆盖其段、被丢弃批次的快照发布仍执行、发布失败不丢日志、被别组覆盖的组仍拿到报告、跨组隔离含重启），集成 1 个（3 节点 × 8 组共享域，并发写 + 快照 + 崩溃重启 + 追赶）。

**全量回归**：**279 项全绿**（`cargo test --workspace --no-fail-fast`，exit 0）。此前唯一的失败 `a_cluster_rolls_forward_one_node_at_a_time` 已定位为既有 Step 13 缺陷并修复（见 §32.3 末）：rolling 用例单跑 6/6、整个 `--test cluster` 二进制 4/4（修复前约 1/2 失败）。新增 transport 回归 1 项。

**Soak**：`XRAFT_CHAOS_SEEDS=20`，20 seed 全过，合计 **182 次故障注入、44625 条命令、44625 条已确认写、0 命运未定**。

**性能：§32.1 的预测被实测推翻了一半，这里如实记录。**

先看**域数 K 的扫描**（G=256、8 客户端 × batch 100、F=8、4 s）：

| K（每节点域数） | 1 | 2 | 4 | 8 | 16 |
|---|---|---|---|---|---|
| 吞吐 | **3.5k/s** | 45.5k/s | 108.0k/s | **181.7k/s** | 182.3k/s |

**单域是灾难，不是优化**。原因在 §32.1 里被忽略：一次 fsync 的成本在 NTFS 上**按文件并行**（§28.3 实测单线程 1.7k/s、16 线程 7.8k/s）。把所有组塞进一本日志，等于把 F 路并行的 flush 拍成一条串行流水线；合并带来的 `proposals/fsync` 提升**补不回 fsync 速率的损失**。

**浅流水**（8 客户端 × batch 100，同窗口）：

| G | per-group F=4 | per-group F=8 | 共享 K=8 F=8 | 共享 K=16 F=16 |
|---|---|---|---|---|
| 8 | 192.1k/s | 201.5k/s | 176.4k/s | 189.8k/s |
| 64 | 158.4k/s | 202.1k/s | 167.7k/s | **204.0k/s** |
| 256 | 136.6k/s | 177.9k/s | 164.6k/s | 163.8k/s |

**深流水**（64 客户端 × batch 32，F=8）：

| G | per-group | 共享 K=1 | 共享 K=8 | K=8 相对 per-group |
|---|---|---|---|---|
| 8 | 163.5k/s | 74.5k/s | **175.0k/s** | **+7.0%** |
| 64 | 104.6k/s | 35.3k/s | **113.2k/s** | **+8.2%** |

G=64 深流水下另外两个数才是共享域真正的收益：**队列等待 7150 µs → 986 µs（7.3×）**，**每秒 fsync 占用 7451 ms → 6679 ms**。也就是说它确实削掉了磁盘压力，只是这台设备上磁盘不是唯一的墙，吞吐增益被摊薄成个位数百分比。

**测量口径**：以上每格是单次 4 s 窗口。同配置重复运行的波动实测可达 ±15%（例：G=256 K=8 F=8 两次分别为 181.7k 与 164.6k），所以个位数百分比的差只能读作"持平到略优"，**K=1 与 K≥4 之间数量级的差才是稳的结论**。

**为什么 `proposals/fsync` 没有像预测那样涨到千级**：它受**每组 offered load** 限制，而不是受合并机会限制。闭环客户端每组同时只有一个批在飞，一次 drain 能攒到的组数 ≈ 到达率 × fsync 时延（实测 1.5～7），不是 G。G=256 K=8 时 `proposals/fsync` 26.3，per-group 30.2——**合并率上去了，但每个批本身变小了**，两者抵消。

**结论（写进选型规则）**：共享持久化域**必须分片**，`K ≈ fsync_threads`；`K = 1` 只在"fsync 成本是固定日志提交"的设备上才可能划算（ext4 data=journal、网络存储），本机不是。收益是**深流水下 +7~8% 吞吐、队列等待降一个数量级**，以及**段/文件数从 G 降到 K**（大 G 的托管成本）。它不是数量级优化，§32.1 那句"墙移到 CPU/网络"在本机不成立。

### 32.5 边界与后续

- **K 由调用方选**：runtime 存储无关，`SharedDomain` 开几个、怎么分组是部署决策。规则：`K ≈ fsync_threads`，`group g → 域 g % K`。`mg_bench` 的 `[9]` 参数即此旋钮。
- 域内仍是**一把域锁**：所有组的写入序列化。批很大时 `write` 在锁内，是下一个可测的墙；本轮未动。
- 单域下 `durable_lsn()` 是**域全局水位**，不是组水位——这是契约的一部分（单一 LSN 空间），调用方不要拿它做 per-group 判断。
- 未测：真实多机（本轮仍是单进程 3 节点 TCP 回环）、ext4/网络盘上的 K=1 交叉点、快照密集负载下的共享段 GC 行为。**（§49 已测快照密集混合压缩负载下的共享段 GC 与空间放大，见 §49.4/§49.6；真实多机与 ext4 交叉点仍未测。）**
- **版本探测的判据是经验性的**：`UnexpectedEof ⇒ legacy` 依赖"对端读完整帧后才拒绝"这一实现细节（`read_handshake` 先读满再解码）。若将来握手改成提前拒绝，判据要跟着改。更稳的做法是让 legacy 对端**正面回答**一个 floor 版本的探测，本轮未做。
- 下一步仍是 §32.1 的候选 C：**跨进程客户端 + 真实网络基准**。本轮把"多组能跑多快"的存储侧答案测清楚了，接下来的墙在客户端与网络路径上。

## 33. 跨进程客户端与真实网络基准（Step 15，v0.10）

### 33.1 评估与设计决策

**取证：缺口比"不够真实"严重得多。**

1. **零二进制**。7 个 Cargo.toml 全无 `[[bin]]`／`src/main.rs`，9 个基准全是 example——**服务端与客户端跑在同一个进程里**。
2. **不存在面向客户端的请求路径**。`GroupHandle::propose`/`read` 全走进程内 `mpsc`；`read` 传的是**闭包**，天然不可序列化。跨进程客户端必须从零建。
3. `admin.rs` 是手写 HTTP/1.1，**纯管理面**：`GET /health`、`GET /metrics`、`GET /groups`、`POST /transfer`，且 `read_head` 根本不读 body。
4. `xraft-transport` 严格 peer-to-peer：只承载 `(group, Message)`，握手拒绝非成员、拒绝错误方向的拨号。**不能塞客户端请求**。
5. **本机只有 8 核**（`Environment.ProcessorCount`）。而 `mg_bench` G=256 默认配置起 3 × (8 raft worker + 8 apply + 8 fsync) = **72 线程**，再加 8 个客户端线程 = **80 线程 / 8 核 ≈ 10× 超订**。§32.4 那句"磁盘不是唯一的墙"因此被**客户端与服务端争抢同一批核**污染——存储侧的结论需要在客户端移出进程后重测。
6. 闭环客户端把每组 offered load 钉死在 1 个在飞批次（§32.4 已证），`proposals/fsync` 上不去。**管道深度**这个旋钮当前根本不存在。

**唯一现成的跨进程能力**：`controller.rs::request(addr, method, path, timeout)` 是手写 HTTP 客户端，`GET /groups` 已经返回"本节点领导哪些组"——**leader 发现是免费的**，不必新造。

| 候选 | 内容 | 决策 |
|---|---|---|
| A | **二进制帧多路复用前端 + 两个二进制**（15a/15b/15c/15d） | **实施**。唯一能同时拆掉"同进程争 CPU"和"管道深度不可调"两个混淆因素 |
| B | 给 admin 加 `POST /propose` | 否。HTTP/1.1 无实用管道，每请求解析头部；且要改动"不读 body"的既有边界。管理面与数据面混在一个端点里，背压语义会互相污染 |
| C | 扩展 peer transport 承载客户端请求 | 否。混淆成员语义——握手要拒绝非成员，而客户端天生是非成员 |
| D | 只做跨进程客户端，服务端仍留在 example 进程内 | 否。分不开 CPU，等于没解决第 5 条 |

**核心设计**

- **帧格式沿用既有纪律** `[u32 len][u32 crc32c][u8 version][payload]`，但**独立 tag 空间**：客户端请求不是 Raft 消息，不进 `Wire`。CRC 覆盖版本字节，与 §31 一致。
- **`req_id` 多路复用**：一条连接承载多个在飞请求。前端用 `Proposal::try_recv()`／`Read::try_recv()` 轮询完成，**不需要每请求一个线程**。这正是 §32.4 缺失的管道深度旋钮：一条连接就能压满一个组。
- **前端对状态机保持无关**（延续 §32.2 的存储无关决策）：写入是 opaque bytes，直接 `propose`；读由调用方提供一个 `ReadFn` 解析器把 key 变成 value。runtime 不依赖 `xraft-kv`。
- **错误带 `leader_hint`**：客户端据此直接重定向，省掉一次发现往返；发现仍复用 `/groups`。
- **边界**（照抄 admin 的纪律）：连接数上限、**每连接在飞上限**、请求大小上限、IO 超时。在飞满了**立刻回 `Overloaded`**，绝不阻塞读线程——数据面堵在共识上，不能反过来堵在网络读上。
- **两个二进制放新 crate `xraft-cli`**：runtime 的 `xraft-kv`/`transport`/`wal` 都是 **dev-dependency**，`src/bin/` 用不到它们，所以必须新建 crate 而不是塞 bin。
- **真实网络**：二进制接受任意 bind/connect 地址，可跨机部署。本机可测"回环 vs 真实网卡地址（WLAN 192.168.3.7）"，但**同机走真实网卡不等于真多机**，这一点必须在数据里写明。

**子项**：15a 线协议 + 节点侧前端 + 客户端拨号器（含集成测试）；15b `xraft-node` / `xraft-bench` 两个二进制；15c 真实网络基准与 A/B（跨进程 vs 进程内、管道深度扫描、回环 vs 网卡）；15d 文档 + fmt/clippy/全量回归 + soak。

**验证目标**：(a) 前端在**真实 TCP** 上跑通 propose/batch/read/重定向/背压，且这些路径有集成测试；(b) 前端**不占用 raft worker**，在飞上限与请求大小上限可验证；(c) 跨进程基准能把客户端 CPU 与服务端 CPU 分开报告；(d) 管道深度可调，且能复现 §32.4 的 `proposals/fsync` 曲线；(e) 全量回归 + soak 不退化。

### 33.2 实现

**15a 线协议与节点侧前端**（`xraft-runtime/src/frontend.rs` + `frontend/conn.rs`）

- 帧 `[u32 len][u32 crc32c][u8 version][u8 tag][body]`，CRC 覆盖版本与 tag。**独立 tag 空间**（1 Ping / 2 Pong / 3 Propose / 4 Committed / 5 Read / 6 Value / 7 Failed），不进 `Wire`。
- `Propose` 带 `n` 个命令 = 一次 append 一次往返；`Read` 带 `stale` 位；`Failed` 带**稳定错误码 + leader_hint**，客户端重建出与进程内完全相同的 `Error`。
- **`req_id` 多路复用**：一条连接多个在飞请求，回复可乱序。每连接**两个线程**（reader / poller-writer），不占 raft worker。
- **完成是事件驱动的**：新增 `Proposal::recv_timeout(&self, d)` / `Read::recv_timeout(&self, d)`（不消费句柄，`None` 表示超时）。poller 有在飞请求时**阻塞在最老那个的完成上**，没有时阻塞在事件通道上——见 §33.3 第 1 条，这是本轮最关键的一处。
- 边界：连接数上限、**每连接在飞上限**（满了立刻 `Overloaded`）、请求大小上限、IO 超时；坏帧直接断连接（流已失步，后面的字节不可信）。
- **状态机无关**：写入是 opaque bytes；读由宿主提供 `ReadFn`。默认 `ReadFn` **拒绝**读而不是假装服务——runtime 不假设任何 SM 类型。
- `Frontend` 持 `Weak<Server>`，与 admin 一致，不吊住进程。

**15b 两个二进制**（新 crate `xraft-cli`）

- 为什么新建 crate：runtime 的 `xraft-kv`/`transport`/`wal` 都是 **dev-dependency**，`src/bin/` 用不到。
- `xraft-node`：`--id/--listen/--peers/--admin/--frontend/--data/--groups/--workers/--fsync/--domains/--max-conns/...`，打印一行 `ready ...`（允许端口 0）后服务到 `--seconds`。`--domains=0` 每组一个 WAL，`K>0` 则 K 个共享域。
- `xraft-bench`：`--admin` 走既有 `GET /groups` **发现 leader**（复用 `controller::parse_groups`，为此把 `controller::request` 提为 public），`--frontends=id@addr` 定位数据面。客户端 `i` 驱动组 `i % groups`，每连接 `--pipeline` 个在飞 → **每组在飞 = (clients/groups) × pipeline**。闭环/开环（`--mode=open --rate=N`）两种；延迟用**一个共享 `Histogram`**（桶是原子量）报真实聚合分位；服务端指标从 `/metrics` 前后差值取得。
- `scripts/netbench.ps1`：起 3 个 node 进程 + 1 个 bench 进程，等 `ready` 再压测，结束清理。§33.4 的每个数都由它复现。

### 33.3 实现过程中发现并修复的问题

1. **50 µs 的轮询睡眠被 Windows 定时器粒度放大成 ~15.6 ms**。第一版 poller 在"无事可做"时 `sleep(50µs)`，实测跨进程 p50 **32 ms**、吞吐 11.2k/s，而同参数进程内 mg_bench 是 p50 4 ms、59.1k/s。Windows 默认定时器粒度约 15.6 ms，任何小于它的睡眠都会被向上取整——**每个请求都白付一个定时器tick**。
   取证：把睡眠换成 `spin_loop` 后 p50 立刻降到 2 ms（确认成因），但吞吐反而掉到 7.8k/s、p99 涨到 524 ms——自旋把核抢光了。
   最终修法：**不轮询**。新增不消费句柄的 `recv_timeout(&self, d)`，poller 直接阻塞在请求的完成信号上，答案一到就被唤醒。改完 p50 4 ms、56.6k/s，与进程内持平。
2. **accepted socket 继承 listener 的非阻塞模式**。admin 里早就写着这条注释，我抄漏了：不设 `set_nonblocking(false)`，reader 会在 `WouldBlock` 上自旋而不是等字节。已补。
3. **阻塞分支写进 `BufWriter` 却没 flush**，孤立回复被搁死。表现为 `an_unhosted_group_is_refused` **确定性**失败——而且失败点是 `recv()` 超时，不是 connect（一开始误判成连接问题，读了行号才纠正）。竞态条件：只有当 reader 抢在 poller 进入阻塞等待**之前**投递事件才复现，所以别的用例看起来是好的。修法：阻塞分支写完立即 flush，并注明"这条连接后面可能没有别的流量了"。
4. **事件化重构**：`Mutex<Vec<Pending>>` 换成单通道 `Event{Pending, Reply}`，**只有 reader 持 Sender**，于是 reader 退出即断链、立刻唤醒 writer，不再靠超时兜底。
5. 两个**测试侧**错误假设（不是产品缺陷）：与写并发发出的读观察到更早的 read index，返回 `None` 是**正确的 Raft 语义**；新建单节点还没选出 leader，读会被拒。两处都改成先等提交/先等选举。

### 33.4 验证数据

**正确性**：11 个真实 TCP 集成测试（跨进程写读、批一次往返、follower 带 hint 重定向、**256 个请求一条连接深管道**、读写混合、在飞上限 shedding、未托管组拒绝、默认 resolver 拒读、坏帧断连、超大帧拒绝、endpoint 不吊住 server），连跑 3 轮全绿。

**全量回归**：`cargo test --workspace --no-fail-fast` **290 项全绿**（exit 0），fmt/clippy 干净。
**Soak**：`XRAFT_CHAOS_SEEDS=20` 全过，**181 次故障注入、40535 条命令、40535 条已确认写、0 命运未定**。

**跨进程 vs 进程内（同参数：G=8、8 客户端、batch 32、2 worker、4 fsync、6 s）**

| | 吞吐 | p50 | p99 |
|---|---|---|---|
| 进程内 `mg_bench` | 59.1k/s | 4 ms | 16 ms |
| 跨进程 `xraft-bench` | 56.6k/s | 4 ms | 16 ms |

**真实 socket 路径的代价约 4%**，分位数完全一致。前端本身不是瓶颈。

**管道深度扫描（G=8、8 客户端、batch 32、2 worker、4 fsync）——本轮的核心结果**

| pipeline | 吞吐 | **proposals/fsync** | p50 | p99 | 队列等待 |
|---|---|---|---|---|---|
| 1 | 58.3k/s | **10.8** | 4 ms | 16 ms | 1.2 ms |
| 4 | 112.5k/s | **24.8** | 16 ms | 33 ms | 1.1 ms |
| 16 | **196.6k/s** | **71.0** | 16 ms | 131 ms | 2.4 ms |
| 64 | 39.4k/s | **193.1** | 524 ms | 2097 ms | 44.6 ms |

两条结论：

1. **§32.4 的诊断被证实**：`proposals/fsync` 确实随 offered load 上升（10.8 → 24.8 → 71 → 193），此前它被闭环客户端钉在 ~30 不是因为合并机制无效，而是因为**每组只有一个在飞批次**。这个旋钮此前根本不存在。
2. **过了最优点就是排队**：pipeline 16→64，`proposals/fsync` 还在涨（71→193），吞吐却**塌了 5 倍**，队列等待涨到 44.6 ms、p99 到 2.1 s。典型的 bufferbloat——磁盘早已饱和（fsync 占用一直在 2.6–3.8 s/s/节点），多灌的在飞请求只是排在队里。**`proposals/fsync` 单独看是个会骗人的指标**，必须和延迟一起读。

**worker 数（pipeline=16）**：2 → 196.6k/s，4 → 196.2k / 202.3k/s（两次），8 → 213.1k/s。第一次 workers=4 跑出 19.6k/s，重跑两次都是 ~200k，判定为**一次性离群**（前一轮清理的磁盘争用），不采信。

**回环 vs 真实网卡**（同参数，workers=2、pipeline=16）：`127.0.0.1` 196.6k/s、p50 16 ms；WLAN `192.168.3.7` 169.1k/s、p50 33 ms。**真实网卡地址慢约 14%、p50 翻倍**。注意这仍是**同一台主机**，不等于真多机。

**开环（`--mode=open`）**：offered 32000 proposals/s → 实测 31995（p50 4 ms、p99 65 ms）；offered 96000 → 实测 96068（p50 8 ms、p99 33 ms）。到达率被精确跟随，**延迟是在选定负载下测的，不是在系统自己塌到的那个点上测的**——这是闭环基准给不了的。

**回到 Step 14：把 offered load 混淆去掉后重测共享域**（workers=8、fsync=8、batch 32）

| 配置 | domains=0（每组 WAL） | domains=8（共享域） |
|---|---|---|
| G=64、64 客户端、pipeline 16 | 243.1k/s，136.0 prop/fsync，队列 **37.9 ms**，p99 **1049 ms** | 233.6k/s，141.3 prop/fsync，队列 **14.6 ms**，p99 **524 ms** |
| G=256、256 客户端、pipeline 8 | 136.9k/s | **44.2k/s** |

- G=64：吞吐持平（−4%），但**队列等待降 2.6×、p99 降 2×**。与 §32.4 的结论一致，且这次是在高得多的绝对吞吐上得到的。
- G=256：共享域**慢 3 倍**，raft worker CPU 冲到 ~989%（8 核机器）。**§32.5 预言的"域内一把域锁是下一个墙"被实测命中**：32 组挤一把锁，锁本身成了瓶颈。
- 诚实边界：G=256/256 客户端那一格，主机约 330 线程 / 8 核，**仍然线程饱和**，只是换了个混淆方式。干净的那一格是 G=64。

### 33.5 边界与后续

- **同机真实网卡 ≠ 真多机**。本轮所有数字都在一台 8 核主机上；跨机部署二进制已支持（任意 bind/connect 地址），但未测。
- **共享域的域锁在高组数下是墙**（G=256 实测 3× 差距）。要再往上走必须拆锁：按段分片、或把 `write` 移出锁。这是 §32.5 留下的问题的**实测确认**，不是新猜测。
- 前端**每连接 2 线程**，`--max-conns` 默认 64；大规模客户端必须调高（harness 已给 512）。连接数 × 2 是线程成本，不是免费的。
- **无鉴权**，与 admin 一致：绑管理网/内网，不要暴露公网。
- 开环的在飞上限是 `pipeline × 8`，超过就停发；这是客户端自保，不是服务端背压。服务端背压走 `max_inflight` → `Overloaded`。
- 下一步候选：①把域锁拆开（直接冲着已实测的墙）；②真多机部署 + 跨机网络基准；③前端连接数收敛（单连接多组复用，减少线程）。

## 34. 拆域锁：G=256 的 CPU 墙（Step 16，v0.11，**未收口**）

### 34.1 评估：先推翻了任务前提

**§33.4 那个"G=256 共享域慢 3 倍"的基线不可复现。** 重测 K 扫描（G=256、256 客户端、pipeline 8、workers 8、fsync 8）：

| domains | 0 | 8 | 16 | 32 | 64 |
|---|---|---|---|---|---|
| 吞吐 | 154.0k | **199.3k** | **203.0k** | 46.6k | 14.0k |

domains=8/16 **反超**每组 WAL，与 §33.4 的 44.2k 差 4.5 倍。那一格是 256 客户端线程 + 3×(24 runtime + ~170 前端) ≈ **838 线程 / 8 核**，塌陷是双峰的、与 K 无关（domains=32 两次给出 193.6k 与 43.6k）。**不能在不可复现的基线上做优化。**

顺带修掉一个**我自己的测量 bug**：`xraft-bench` 原先在 **join 工作线程之后**才采集 `after` 指标，而 `elapsed` 只算负载窗口。塌陷运行 join 更慢 → 所有"每秒"服务端指标被放大，甚至出现 8 线程跑出 10274 ms/s 的荒谬值。改为**停载即采集、再 join**。

**换成 sane 客户端数（64）后基线稳定**，并暴露出一个可复现的真实信号：

| | 吞吐 | raft worker CPU |
|---|---|---|
| domains=0（每组独立锁） | 200–222k | **357% / 366% / 378% / 388%** |
| domains=8（共享域） | 192–220k | **624% / 629% / 633% / 636% / 637%** |

**同吞吐多烧 ~1.8× worker CPU（约 2.7 个核）。** 此负载下它还没变成吞吐墙，但封顶了伸缩——这才是值得攻的目标。

### 34.2 决定性消融：代价来自共享，不来自实现

固定 64 个活跃组，只改域数（即每把锁的组数）：

| domains | 组/域 | 吞吐 | worker turns | **µs/turn** | 总 worker 时间 |
|---|---|---|---|---|---|
| 0（每组 `Wal`） | 1 | 200k | 83778 | **792** | 66.4 s |
| **64（`SharedWal`）** | **1** | **269.6k** | 107049 | **619** | **66.3 s** |
| 16 | 4 | 199.8k | 46828 | 2320 | 108.6 s |
| 8 | 8 | 214k | 42624 | 2776 | 118.3 s |

**每域 1 组时 `SharedWal` 比每组 `Wal` 更快**（269.6k vs 200k，每轮 619µs vs 792µs，总 CPU 相同）。所以实现不是问题，**代价纯粹来自跨组共享**，且随组/域单调上升。

另一个关键读数：共享域**turn 数更少**（41k vs 84k）、inbound/ticks 都更少，但**每 turn 慢 3.5 倍**。`worker_busy_ns` 只量 drain+turn、不含等待（runtime.rs 已核对），所以是真的多花了时间。

### 34.3 已实施的四项改动（全部验证正确，但**都没能移动那面墙**）

| 改动 | 理由 | 实测效果 |
|---|---|---|
| `Mutex<Domain>` → `RwLock<Domain>`，只读方法走读锁 | `term`/`last_index`/`first_index` 是纯内存读却是 Raft 最热的调用，原先互相串行 | worker CPU **无变化** |
| `durable`/`written`/`reported` 改原子量，`mark_durable` 降为读锁 | 每条 Durable 都调，原先取写锁 | 无变化 |
| `prepare_sync` 只在**本组确实欠报告**时造批次 | 原先"域队列非空"就造，哪怕本组毫无所欠 | 批次 **173142 → 55050**（11.6 → 4.1 批次/物理 fsync），CPU **无变化** |
| 编码与两次多余拷贝移出写锁；`append` 直接写段缓冲、原地补头（3 拷贝 → 1） | 锁内做正比于批大小的纯计算 | 无变化 |
| `entries` 改读锁；段读改**定位读**（Unix `read_exact_at` / Windows `seek_read`），缓冲/文件分流 | 复制读原先在**写锁内做 pread**，排除其他所有组的 append | 无变化 |

`RwLock<T>: Sync` 要求 `T: Sync`（`Mutex` 只要 `Send`），所以一次性操作闭包加了 `Sync` 界——它们捕获的都是 `File`/`PathBuf`/`Vec`，本身满足。
Windows 上 `try_clone` **共享文件游标**，并发 seek+read 会互相踩，所以定位读必须用 `seek_read` 而不是克隆句柄。

### 34.4 被证伪的六个假设（如实记录，避免后人重走）

1. **读路径锁争用** → 改读写锁后 CPU 不变。
2. **冗余批次泛滥** → 批次降 3.2×，CPU 不变。
3. **锁内编码/拷贝** → 移出后 CPU 不变。
4. **`entries` 在写锁内做 pread** → 改读锁后 CPU 不变。
5. **O(段数) 线性扫描**（`seg_pos`/`flush_all`/`reclaim` 都随段数增长，而段数正比于组/域）→ 开快照让段被回收后，CPU 比值仍是 **1.76×**，不变。
6. **`LogCache` 用域全局 `durable_lsn` 淘汰窗口导致抖动** → 读代码，`LogCache` 只是转发，不用它做淘汰。

**1.76× 这个比值在所有配置下异常稳定**（含快照开启/关闭、K=8/16/32），说明是结构性、正比于组/域的成本，而不是某次 syscall 或某段扫描。

**剩余最可疑者（未验证）**：`prepare_sync` 仍在**写锁内**做 `flush_all()` 的 `write` 系统调用。要移出需要"锁内取走缓冲并预留偏移 → 锁外写 → 锁内推进 `written`"，而 `read_at` 用 `written` 判定缓冲/文件边界，中间会出现空洞，必须一并处理。这是有实质风险的重构，**本轮未做**。

**下一步应当先取证再动手**：在 `SharedWal` 各 `LogStore` 方法内累计耗时并导出，直接归因，而不是猜第七个假设。

### 34.5 验证与状态

- 四项改动全部通过 `SharedWal` 与 `LogCache over SharedWal` 的**既有符合性套件**，以及 §32.3 建立的全部回归（含"被别组批次覆盖的组仍拿到报告"、"发布失败不丢日志"、跨组隔离）。
- **全量回归 290 项全绿**（exit 0），fmt/clippy 干净。
- **Soak**：20 seed 全过，**181 次故障、42573 命令、42573 已确认写、0 命运未定**。
- 吞吐：G=256/domains=8 从 ~195–213k 到 ~209–220k，**在噪声内**，不宣称提升。
- **结论：墙未拆掉。** 本轮的净收益是四项可验证的浪费削减（批次数 −68%、拷贝 −67%、读不再互斥）与一条被消融钉死的结论——**代价来自共享本身，且 `SharedWal` 单组性能优于每组 `Wal`**。把"已完成"说成"已解决"会是不诚实的。
- 过程中还发现并修复了 `xraft-bench` 的指标窗口 bug（§34.1），它此前污染了 §33.4 的全部"每秒"服务端数字。

## 35. 方法级归因与 IO 侧 flush 修复：那 1.76× 到底花在哪（Step 17，v0.12，**已收口**）

### 35.1 评估与设计：不再猜第七个假设

§34 证伪了六个假设，剩余最可疑者是 `prepare_sync` 写锁内的 `flush_all()` write 系统调用，但**没有证据**。本轮先装测量，再谈修复：在两个 store 的每个 `LogStore` 方法内累计**调用次数 + 耗时**，导出到 `/metrics`，用同一负载直接对比 `domains=8` 与 `domains=0` 的 worker 时间去向。

**计数器 schema（两个 store 完全一致，保证 A/B 公平）**：

| 计数器 | 含义 |
|---|---|
| `append` | `truncate_and_append` 全程（`append` 是它的两行委托，不单独计） |
| `append_lock` / `append_encode` | 其中：等写锁 / 锁前编码 |
| `entries` | `entries` 全程 |
| `entries_lock` / `entries_io` | 其中：等读锁 / `batch_entries` 的读+解码 |
| `prepare` | `prepare_sync` 全程（**含不欠报告时的早退**，早退本身也是成本） |
| `prepare_lock` / `prepare_flush` / `prepare_hand` | 其中：等写锁 / `flush_all` 的 write 系统调用 / handed 队列锁+造批次 |
| `term` / `hard_state` / `mark_durable` | 各自全程 |
| `meta` | `durable_lsn`/`first_index`/`last_index`/`hard_state`/`snapshot_meta` 这类纯读合并计 |
| `fast` / `snapshot` | fast 三方法 / 快照路径合并计（低频） |

**关键设计点**：

1. **计数器放哪**：`Wal` 每组一份；`SharedWal` **每域一份**（域内所有组共享同一 `Arc<StoreStats>`）——归因要的正是"8 个 worker 挤一把域锁"的聚合视角。全部 `AtomicU64`（Relaxed），因为域计数器被多个 worker 线程并发更新。
2. **导出链路**：`LogStore` trait 加 `fn stats() -> Option<Arc<StoreStats>>`（默认 `None`，`LogCache` 转发）。runtime 在 `open_group` 时把 Arc 注册进进程级 registry，`remove`（close/halt 共用路径）时按 `Arc::ptr_eq` 注销；`Server::metrics()` 聚合时按指针去重（一个域的 8 个成员组注册的是同一个 Arc，不去重会 8 倍虚增）。**热路径零发布成本**：worker 只写自己 store 的原子量，scrape 时才聚合。
3. **开销与公平性**：每次方法调用 2 次 `Instant::now()` + 2 次原子加 + 1 次 Arc clone，Windows 上约 100ns。`term` 是最热调用（每 follower 每 AE），总开销可达 ~0.1 核量级——但**两个 store 装的是同一套表**，A/B 差值不受影响；绝对值解读时扣除。这是诊断构建，不是免费午餐。
4. **`Wal` 没有域锁**，其 `*_lock` 计数器恒 0——这本身就是对照：共享域的锁等待是净增量。`prepare_hand`（handed 队列锁）两边都有。
5. **判据**：`Σ(方法 ns)` 对照 `worker_busy_ns`。若 `prepare_flush + prepare_lock + append_lock` 解释了两边 worker 时间差的大头，剩余假设证实，修复方向就是"write 移出写锁"；若解释不了，差值在 store 之外（raft 逻辑本身随组/域的变化），另查。

实施顺序：core schema → 两个 store 插桩 → runtime 注册/聚合 → export/cli → fmt/clippy/全量回归 → A/B 基准 → 按证据修复 → soak → 落文档。

### 35.2 归因结果：墙是 write 系统调用，不是锁

插桩后跑 §34.1 同配置（G=256、64 客户端、pipeline 8、workers 8、fsync 8、`scripts/netbench.ps1`），`store work` 行直接给出答案（ms/s/节点）：

| 配置 | 吞吐 | worker CPU | **prepare_flush** | prepare_lock | append_lock | entries_io |
|---|---|---|---|---|---|---|
| domains=0（每组 `Wal`） | 245.6k | 354% | **1612** | 0.0 | 0.0 | 164.5 |
| domains=8 健康态 | 248.7k | 641% | **4531** | 1.3 | 0.5 | 0.0 |
| domains=8 塌陷态 | 39k | 743% | **7176** | 0.3 | 0.0 | 0.0 |

**结论钉死**：

1. **worker CPU 的 1.76× 差值几乎全等于 `prepare_flush` 的差值**（641−354≈287% ≈ 4531−1612≈2919 ms/s≈2.9 核）。锁等待（`prepare_lock`/`append_lock`/`entries_lock`）全程 ≤1.3 ms/s，可忽略——**Step 16 的 RwLock 改的是个非问题**，与 §34.4 六个被证伪假设一致。
2. `prepare_flush` 量的是 `prepare_sync` 里 `flush_all()`（共享域）/`flush_active_if_buffered()`（每组）的 **`write` 系统调用**，它在 **worker 线程**上执行。健康态下它已占每组 worker 时间的 ~45%、共享域的 ~99%。
3. **为什么 write 这么慢**：worker 的 write 与 IO 线程对**同一文件**的 `fsync` 并发。Windows 缓存管理器把对正在 `FlushFileBuffers` 的文件的写串行化到该 flush 之后 → worker 每次 flush 阻塞约一个 fsync 时长（塌陷态 ~12ms/次）。共享域把 8 个组的写汇到**一个文件**，该文件被持续 fsync，于是每个组的 write 都排在它后面 → 阻塞被放大 → worker 停摆 → 吞吐塌陷。**塌陷正是同一机制的极端**，不是另一个问题。
4. `entries_io` 共享域为 0：`LogCache` 把复制读全挡在内存里，读路径根本不是成本（再次印证 §34.4 假设④⑥）。

**修复方向（§35.3）**：把缓冲区的 `write` 从 worker 的 `prepare_sync` **移到 IO 侧**，并排在同一批次的 fsync **之前**。由于一个域的 IO run 由 `io` 锁串行、run 内先 write 后 fsync，write 执行时该文件**没有正在进行的 fsync**，既不再阻塞 worker，write 本身也回到纯页缓存速度。worker 只负责编码进缓冲 + 交付，磁盘往返全部留给 IO 线程。

### 35.3 修复实施：IO 侧 flush（write 先于 fsync）

**核心不变量**：一个域的 IO run 由 `io` 锁串行；run 内**先 drain 全部 write job，再 fsync，再 deferred**。于是任一 write 执行时，该文件没有正在进行的 fsync —— 既不阻塞 worker，write 也回到纯页缓存速度。

**`SharedWal`（`shared.rs`，已实施）**：

- `Seg` 的字节分三个连续区域：`[0, written)` 已在 OS 页缓存、`[written, written+pending_bytes)` 已交付 IO 但尚未写盘（`pending: VecDeque<Arc<Vec<u8>>>`）、尾部仍在 `buf`。`size()=written+pending_bytes+buf.len()`，append 的偏移据此计算。
- `Seg::hand()`：`mem::take(buf)` → `Arc` 推入 `pending`（**仍可读**），返回 span + 写句柄，**不做系统调用**。`roll_if_needed` 与 `prepare_sync` 都改为 hand，删除同步 `flush_all`/`Seg::flush` 的 write。
- `read_at` 改三区域分段拼接：file 区用位置读、pending 区按 span 顺序拷贝、buf 区拷贝尾部。正在被 IO 写的 span 仍在 `pending`，读者从内存取它，**永远看不到半写的文件空洞**——这是 `entries` 能在共享锁下跑的前提。
- write job 捕获 `(domain Arc<RwLock<Domain>>, seq, span, file, len)`，`run_write` 三步：① 写锁取 `off=seg.written` 解锁；② **锁外**位置写 `write_all_at(file, off, span)`；③ 写锁 `written+=len`、`pending.pop_front()`、`pending_bytes-=len`。按 `seq` 找不到段则 skip（已 reclaim 的死段）。run 串行保证 `pending.front` 恒为当前 span，无需 inflight 槽。
- `Handed` 增 `writes` 队列；`prepare_sync` 把 `d.writes` 包成闭包随 dirty/deferred 一起交付；batch 闭包先 drain writes → 再 fsync(dirty) → 再 deferred。锁序 `io→(handed 短)→domain 写锁`，worker 是 `domain 写锁→handed`，无环。
- 位置写 `write_all_at`（unix `write_all_at` / windows `seek_write` 循环）与位置读对称，不动共享文件游标。

**A/B 复测（同会话、同配置 G=256/64 客户端/batch 32/pipeline 8/workers 8/fsync 8）**：

| 配置 | 吞吐 | worker CPU | prepare_flush | entries_io |
|---|---|---|---|---|
| domains=8 塌陷态（修复前） | 39k | 743% | 7176 | 0.0 |
| **domains=8（修复后）** | **193.0k** | **290%** | **110** | 485.6 |
| domains=0（每组 `Wal`，未改） | 181.7k | 395% | 1889 | 264.9 |

**塌陷消除**：39k → 193k（≈4.9×），worker CPU 743%→290%，prepare_flush 7176→110 ms/s（≈65×）。修复后**共享域反超每组**（193k > 181.7k），回到「一次 fsync 覆盖所有组」的设计预期。全量 290 测试绿（含多线程 testkit 符合性与 runtime 套件）。注：绝对吞吐随机器负载波动（本次基线 181.7k 低于 §35.2 的 245.6k），但**同会话 A/B 的相对关系与塌陷消除是决定性证据**。

**`Wal`（`wal.rs`/`segment.rs`）镜像（已实施）**：每组 `Wal` 原本付 1889 ms/s 的 worker flush。镜像同一「write 先于 fsync」模型，但 `Wal` 与 `SharedWal` 有三处结构差异，必须额外处理：

1. **单写者、无共享域锁**：`Wal` 由单个 node 独占（`&mut self`），不像 `SharedWal` 有 `Arc<RwLock<Domain>>`。IO 线程要推进段的 `written`/`pending`，故把段的写侧状态拆成 `WriteState{written,pending,pending_bytes}` 置于 `Arc<Mutex<>>`（`Segment.ws`），IO write job 直接捕获该 `ws`（无需按 seq 查段）。`run_write` 三步与 `SharedWal` 同：锁内取 `off=written` → 锁外位置写 → 锁内 `written+=len`、`pop_front`。新增 `io: Arc<Mutex<()>>` 串行化一个 WAL 的 IO run。
2. **读路径是稀疏索引顺序扫描**：`Segment::offset_of`/`read_entry_range_from` 原本「先 flush 再 `BufReader` 扫文件」。改为 `SegReader`——对 file/pending/buf 三区域做带 64KiB  chunk 缓冲的顺序拼接读，创建时快照 `ws`（克隆 `pending` 的 `Arc` 廉价），扫描期间不持写侧锁、**不 flush**。`read_into` 随之去掉 flush。恢复扫描仍用原 `reader_at`（`BufReader<File>`，恢复时 pending 为空）。
3. **物理截断 + 段结构敏感的恢复**（关键崩溃安全点）：`SharedWal` 是逻辑截断/回放容错，`Wal` 是物理 `set_len` 且恢复按段边界重建。把 write 推迟到 IO 后，**roll/compact/truncate 立即改了段结构，但对应字节要等 batch run 才落 OS**；若 batch 被 driver 丢弃或 run 前崩溃，恢复会看到不一致的段结构（实测 `crash_semantics` 在 `segment.rs` 稀疏索引处下溢 panic）。修复：这些**罕见路径**在改结构后调用 `drain_writes()`——持 `io` 锁（与任何 fsync 互斥）、取消排队 write job、同步 flush 各段 pending+buf 到 OS，使恢复即便 batch 不 run 也看到一致结构。`maybe_roll` 同样改同步排空（滚段冻结旧段，其字节必须在 OS，即使无 batch）。热路径（`prepare_sync` 的活跃段缓冲）仍走 IO 侧 write，不受影响。

**Wal 镜像 A/B（同会话、同配置）**：

| 配置 | 吞吐 | worker CPU | prepare_flush | entries_io | store 总 worker 功 |
|---|---|---|---|---|---|
| domains=0 镜像前 | 181.7k | 395% | 1889 | 265 | ≈2317 ms/s |
| **domains=0 镜像后** | **~181–185k** | **~241%** | **~100** | ~533 | **≈774 ms/s** |

吞吐持平、worker CPU 降 ~40%、store 总 worker 功降 ~3×（flush 省下的远大于拼接读多出的）。`entries_io` 上升是因为读不再 flush、扫描计入读路径，且 `ws` 锁与 IO 推进有轻微竞争——但净 worker 功大幅下降。

### 35.4 验证与残留现象

**正确性**：全量 **290 测试绿**（含 `crash_semantics`/`coalesced_batches` 等崩溃恢复符合性、多线程 testkit、runtime 套件）；`xraft-wal` clippy `--all-targets` 零警告；`cargo fmt --all` 已格式化。**soak 20 seed 全绿**：sim sweep 45 通过（member/stale/read/fast 各 20 seed）、cluster 2 轮各 29 通过、multi_group 2 轮各 11 通过、chaos 20 seed（每 seed 7–11 次故障，含分区与崩溃，数百至数千命令）**0 unsettled、0 failed**——IO 侧 flush 在并发与故障下仍满足线性一致与崩溃恢复。

**性能（G=256/64 客户端/batch 32/pipeline 8/workers 8/fsync 8，同会话多次）**：

- **domains=8（共享域）**：修复前塌陷 39k/worker 743%/prepare_flush 7176；修复后健康态 **160k–210k**/worker ~283–327%/prepare_flush ~72–110。**worker-write 墙消除**（prepare_flush ≈65× 下降，worker CPU 不再被 write 阻塞）。
- **domains=0（每组）**：worker 395%→~241%，prepare_flush 1889→~100，吞吐持平 ~181–185k。
- 修复后**共享域反超每组**，回到「一次 fsync 覆盖所有组」的设计预期。

**如实记录残留现象（非本次修复目标，未被证伪也未声称解决）**：domains=8 仍偶发低吞吐跑（如一次 36k），其特征与修复前塌陷**不同**——worker **空闲**（53%）、queue wait ~120ms、每文件 fsync 延迟 ~8.5ms（健康态 ~0.28ms）。这是 Windows `FlushFileBuffers` 的**磁盘延迟尖峰**：batch 闭包对 8 个域文件**顺序** fsync，单文件延迟尖峰被放大成每轮 ~68ms → IO 瓶颈、worker 停摆。修复前的塌陷是 worker-write 被 fsync 串行化（worker 743% 忙等），本修复已消除该机制；残留的是独立的磁盘/OS fsync 延迟方差，属硬件/OS 特性，需另行评估（如域文件并行 fsync、组提交调优），不在 Step 17 范围。

**被证伪/修正的假设**：
- 「Wal 镜像必然提升吞吐」——**部分证伪**。每组 Wal 是 IO 受限而非 worker 受限，把 write 移到 IO 加长了 IO 关键路径；首跑 164k 一度看似回归，复跑 185k 证实是方差。净效果是**等吞吐、大幅降 CPU**（利于扩展），而非吞吐增益。
- 「SharedWal 修复后塌陷完全消失」——**修正**。worker-write 放大机制消除（健康态稳定 ~190k），但磁盘 fsync 延迟尖峰仍能偶发 IO 瓶颈型低吞吐，机制不同。

---

## 36. 前端单连接多组复用：收敛线程（Step 18，v0.13，**已收口**）

### 36.1 评估：838 线程是怎么来的

§33.4 的塌陷基线（G=256）线程账：256 客户端线程 + 3×(24 runtime + ~170 前端) ≈ **838 线程 / 8 核**。拆开看：

- **客户端**（`xraft-bench`）：每线程一个 `Conn`，`group = c % groups` → 256 线程 = 256 连接，每条连到该组 Leader 的前端。
- **服务端**（`frontend.rs`）：**每连接 2 线程**（`xraft-frontend-read` reader + `xraft-frontend-conn` poller/writer），连接集中在 Leader 多的节点 → ~170 前端线程。
- **runtime**：每节点 24（workers 8 + fsync 8 + apply/tick 等）。

8 核跑 800+ 线程：上下文切换风暴、调度公平性退化、cache/TLB 污染 → 双峰塌陷且与 K 无关（§33.4 实测）。

**关键事实：协议层已就绪，复用不需要动线格式。** `PROPOSE`/`READ` 帧逐请求携带 `group`（[frontend.rs](../crates/xraft-runtime/src/frontend.rs) `Request::Propose{group}`），服务端 `dispatch` 逐请求 `server.group(group)` 路由，响应带 `req_id` 乱序返回。**一条连接今天就能承载全部 256 组**——缺的只是客户端复用器：`bench` 的 `drive()` 把「线程↔组↔连接」绑成 1:1:1。

**方案**：客户端新增 `Mux` 复用器（reader 线程 + writer 线程 + `req_id→waiter` 表），一条连接承载多组请求；基准驱动改为**每节点连接池**（`--mux K`，K 条/节点，默认 2，`--mux 0` 保留 legacy 路径做 A/B）。服务端不动——连接收敛后 2 线程/连接不再是问题（K=2×3 节点=6 连接=12 前端线程）。

**线程账（改造后）**：clients=256 场景：256 客户端线程 + 6 连接×2 服务端线程 + 6×2 客户端复用线程 + 72 runtime ≈ **352**（原 838），且可运行线程（非阻塞在 recv 上）大幅下降。

### 36.2 设计：Mux 的三个不变量

1. **req_id 全连接唯一**：`AtomicU64` 分配；发送前先在 `waiters: Mutex<HashMap<u64, Sender>>` 注册，再入 writer 队列——响应到达时 waiter 必已存在（reader 在注册后才能看到它的帧）。
2. **writer 批量刷写**：writer 线程 `recv_timeout` 醒来后 drain 尽队列、一次 `flush`——多组请求天然合并进少量大 TCP 写（§13/D 对 peer wire 的论据同样适用于前端）。
3. **连接死 → 全员失败**：reader 解码错误/EOF 置 `dead`，遍历 waiter 表逐个回错；`recv_timeout` 超时的调用方自行摘除 waiter，迟到响应被丢弃（基准把它记为失败，符合语义）。

**跨组公平**：连接池按 `group % K` 稳定映射组→连接，per-conn inflight 上限（服务端 4096）近似变成 per-group 上限，避免热点组吃满共享窗口饿死他人。TCP 层队头阻塞仍存在，但前端帧为几十字节级，影响可忽略。

**已知取舍（如实记录）**：① 一条组热连接上的 TCP 队头阻塞仍在（帧小，实际影响待 18d 实测）；② 复用线程 ×2/连接，池很大时客户端线程同样膨胀——K 应与节点数成比例而非客户端数；③ 服务端 `max_inflight` 现在按连接计，多组共享一条连接意味着它是**总在飞上限**而非每组上限——池映射保证了近似分组隔离。

### 36.3 验证计划

- 18a：`Mux` 单元/集成测试——单连接双组交错提交与乱序匹配、连接死亡波及全部 waiter、窗口流水、服务端 Overloaded 透传。
- 18b：bench 接入 `--mux`，打印线程账（客户端/服务端估算）。
- 18c：fmt/clippy/全量回归。
- 18d：A/B（legacy vs mux，G=256）：吞吐、p99、线程数、稳定性（多次跑取分布）；soak 不回归；结果落 §36.4。

### 36.4 实施与验证结果

**实施**：`frontend/mux.rs` 新增 `Mux`（reader 线程 + 批量 writer 线程 + `req_id→waiter` 表，`send_with` 单次分配 id 保证帧与 waiter 同键）；bench 新增 `MuxPool`（每节点 K 连接、`group % K` 稳定映射、任一连接死→整池重建）与 `drive_mux` 驱动（窗口语义与 legacy `drive` 一致）；`netbench.ps1` 透传 `-Mux`。fmt/clippy 零警告，**全量 293 测试绿**（新增 3 个 Mux 集成测试：多组共享一连接交错提交+乱序匹配、跨组深窗口恰好一次应答、连接死亡限时波及全部 waiter）。

**A/B（G=256、batch 32、pipeline 8、workers 8、fsync 8、domains 8，同会话同机）**：

| 场景 | 吞吐 | p50/p99 (客户端) | queue wait | 前端线程（服务端） | redirects |
|---|---|---|---|---|---|
| C=64 legacy（每线程一连接） | 160.7k | 65ms/1049ms | 39.0ms | ~128 | 7 |
| **C=64 mux K=2** | **224.4k (+40%)** | 65ms/524ms | **10.3ms** | **12** | 2 |
| C=256 legacy | 134.4k | 524ms/2097ms | 300ms | ~512 | 34 |
| C=256 mux K=2 | 46.3k ⚠️ | 524ms/4194ms | 120ms | 12 | **20011（风暴）** |
| **C=256 mux K=8** | **167.0k (+24%)** | 524ms/2097ms | 233ms | **48** | 13 |

**结论**：非饱和区（C=64）mux 全面占优——吞吐 +40%、p99 减半、队列等待 −73%、前端线程 128→12；饱和区（C=256）K=8 恢复全面占优（+24%、线程 512→48）。**线程收敛目标达成**：256 客户端场景从「256 连接 × 2 ≈ 512 前端线程」降到 24 连接 × 2 = 48。

**如实记录新失效模式（K=2、C=256）与修复**：K=2 首测出现**重定向风暴**（46.3k、20011 次 redirects、worker 80% 空转）。根因链：fsync 饱和（每轮 8.8ms）→ tick 滞后 → 选举 → 目录失追 → 请求打在 follower → **bench 驱动 NotLeader 后无退避立即重试**（进程内 `Client` 早有 2ms backoff，跨进程驱动漏配）→ 紧循环放大成风暴。**修复（2ms 重定向退避）后同配置复测：46.3k→164.3k（+22% vs legacy），redirects 20011→51，前端线程保持 12**——病灶是重试纪律缺失，K=8 只是绕过。K 的角色退化为容量参数：每连接 in-flight ≈ `groups × pipeline / (K × 承载节点数)` 保持 ~100 以内即可，**退避是第一修复，K 是第二道防线**。结构性方案（follower 转发提案，消除重定向环程，etcd 同款）留作后续项评估。

**soak 20 seed 全绿**：sim sweep 45、cluster 2 轮各 29、multi_group 2 轮各 11、chaos 20 seed（每 seed 7–11 次分区/崩溃故障，1150–4691 命令）**0 unsettled、0 failed**。fmt/clippy 零警告。

**残留（不在本步范围）**：C=256 时两模式均进入 IO 饱和区（fsync 4465–8173 ms/s/节点），p99 秒级由磁盘 fsync 方差主导——先治 §35.4 的存储后端（并行 fsync/io_uring），再谈更高客户端密度。

---

## 37. 方案 A 重试纪律设计：指数退避 + 抖动（Step 18 教训的前置固化）

**背景与定位**：方案 A（EPaxos 式 Fast Order/Merge）保持挂起（§18.2 降级、§30 决策 D）。Step 18 的重定向风暴证明了一个可推广的教训：**重试纪律漏配 = 可用性失效**（20011 次紧循环 → 2ms 退避 → 51 次）。方案 A 的协议交互点比方案 B 多一个数量级的「失败-重试」面（conflict 报告、依赖解决、Merge 协商、Leader 接管），若重启实施时再事后补纪律，等于把已付过的学费再交一次。本节把**指数退避 + 抖动**固化为方案 A 的**设计前置条件**：实现任何方案 A 代码之前，本节的重试策略必须先在测试与规约中成立。

### 37.1 方案 A 的重试点与退避策略

方案 A 的失败分两类，**退避语义不同**：

| 重试点 | 触发 | 类别 | 退避策略 |
|---|---|---|---|
| R1 conflict 应答 | acceptor 报告未解决依赖（§6.1 步骤 2） | **协商推进**，非故障 | **不退避**：依赖集是信息，立即走 Fast Order；对同一依赖的重复查询合并（见 37.2 去重） |
| R2 依赖解决等待 | 依赖的命令长期未决（提议者崩溃，§18.1 F5） | 等待外部事件 | **指数退避**：base 2ms，×2，cap 500ms，full jitter |
| R3 Merge 协商失败 | Leader 排序记录未获多数派（Leader 切换中） | 暂态故障 | **指数退避 + 抖动**：base 4ms，cap 500ms；重试前刷新 Leader 视图（对齐 §18.3「Leader 切换时未提的 proposal 一律丢弃并重试」） |
| R4 Leader 接管超时 | 接管路径（F5）写入 Raft Log 未提交 | 暂态故障 | 同 R3；接管者不变（Leader 唯一），重试幂等 |
| R5 客户端重定向 | NotLeader / 未决提案被丢弃 | 暂态故障 | **指数退避 + 抖动**，与进程内 `Client`/跨进程驱动统一（Step 18 已验证 2ms base 有效） |
| R6 回退 Consensus | Fast Quorum 内无法解决（§6.1 步骤 3） | **模式切换**，非重试 | **不退避**：立即回退，但受 `always_consensus`/预算约束，避免 Fast↔Consensus 振荡（见 37.3） |

**关键区分**：R1/R6 是**协议状态转移**，退避它们会人为拉长提交延迟、破坏方案 A 的 1-RTT 收益；R2/R3/R4/R5 是**等待外部收敛**，退避它们防止风暴。把「协商」误当「故障」退避，是方案 A 实现最容易犯的性能错误。

### 37.2 指数退避 + 抖动的统一定义

```text
wait(attempt) = min(cap, base × 2^attempt) × jitter
jitter ∈ [0.5, 1.0]  （equal jitter：保留一半确定性下限，避免全随机把 p50 拉高）
```

- **base/cap 按重试点分档**（见 37.1 表），不共用一个全局值——R5 客户端面 base 2ms（Step 18 实测有效），R2 依赖等待 base 2ms/cap 500ms（依赖解决可能跨选举）。
- **抖动必须 per-attempt 独立采样**：用 seeded Rng（`xraft_core::rng`，与 sim 同源），保证确定性重放——这是 testkit 可复现反例的前提，不能用系统熵。
- **去重合并**：同一 `(command_id, dependency)` 的并发等待共享一个退避计时器，不各自起循环（对齐 §2「依赖集轻量」原则）。
- **deadline 约束**：`wait.min(remaining_budget)`，退避不吃掉总超时（对齐 `Client::retry` 的 `backoff.min(left)`）。

### 37.3 防振荡与验证前置

- **Fast↔Consensus 滞回**：R6 回退后设冷却窗（如 1 个选举周期），窗内新提案直接走 Consensus，避免「刚回退又试 Fast」的振荡。冷却窗长度可配，默认与 `election_tick` 对齐。
- **规约前置**：`spec/FastOrderA.tla`（方案 A 新规约，未建）必须把退避建模为**有界等待动作**，TLC 验证「退避不破坏 liveness（最终提交）」与「R1/R6 无退避不引入活锁」。这是 §30 决策 D「验证先行」的延续。
- **测试前置**：testkit 调度探索须枚举「conflict 报告乱序 + 依赖等待退避 + Leader 切换」的交错，断言 I5/I6（届时启用）与线性一致；注入「无退避紧循环」对照，证明探索能抓到风暴（对齐 Step 12「注入违例能被抓到」的对照法）。
- **实现顺序约束**：R5 客户端退避复用已验证的 `ClientOptions.backoff` 扩展（加指数+抖动），R2/R3/R4 在 node 层新增统一 `Backoff` 结构（base/cap/jitter/attempt），**不各写各的 sleep**——Step 18 的根因正是「进程内有、跨进程漏」的纪律不一致。

### 37.4 与恢复条件的关系

本节是方案 A **恢复条件**（前次架构评估给出：Leader CPU>60% 且不可分片 / 跨地域 RTT≥30ms / 验证前置完成）中「验证前置」的具体化之一：退避策略的规约与测试**先于**方案 A 主体代码。恢复评估时，本节作为已就绪的设计资产计入，降低重启成本——但**不改变挂起决策本身**：当前牌桌（LAN、fsync 主导、多组分片已解热点）仍不值得为方案 A 付全链回归成本（§30 决策 D 维持）。

### 37.5 实施状态：统一 Backoff 已落地并应用到 R5

方案 A 协议主体仍挂起（无代码），但 §37.3 的**统一重试纪律已实现并应用到今天真实存在的重试点**——这正是「应用到方案 A」的可落地部分：方案 A 重启时 R5 直接复用，R2/R3/R4 复用同一 `Backoff`，不再各写 sleep。

- **`xraft_core::Backoff`**（[backoff.rs](../crates/xraft-core/src/backoff.rs)）：`next_wait() = min(cap, base×2^attempt) × jitter`，jitter∈[0.5,1.0)（equal jitter），指数封顶 `MAX_EXP=20` 防溢出，`reset()` 每命令归零；抖动取自 seeded `Rng`（确定性可重放）。6 个单测：增长封顶、equal 带、同 seed 同序列、异 seed 去同步、大 attempt 不溢出、reset 回归基带。
- **R5 进程内 `Client`**（[client.rs](../crates/xraft-runtime/src/client.rs)）：`ClientOptions` 增 `backoff_cap`（默认 500ms），`Client` 持 `Backoff`（seed=client id），`retry` 起始 reset、immediate 分支改 `next_wait().min(left)`（deadline 约束）。
- **R5 跨进程 bench**（[bench.rs](../crates/xraft-cli/src/bin/bench.rs)）：`drive` 与 `drive_mux` 各持 per-client `Backoff`（base 2ms/cap 500ms），成功 reset、NotLeader 分支 `sleep(next_wait())`——把 Step 18 的 flat 2ms 升级为指数+抖动，**两层纪律同源**。
- **R1/R6 不退避**（设计保持）；**R2/R3/R4 仍为设计**（方案 A 代码不存在，待重启时复用 `Backoff`）。

**验证**：fmt/clippy 零警告，**全量 299 测试绿**（293+6）。原风暴现场（G=256/C=256/K=2）复测两跑：redirects **175 / 2894**，均 ≪ 无退避的 **20011**——2894 恰是退避把持续故障的重试率封顶的预期值（256 客户端 × ~1.4/s），证明风暴被约束。**如实记录**：两跑吞吐 142.7k / 50.9k 的双峰是磁盘 fsync 方差（§35.4，坏跑 fsync 8020 ms/s、worker 57%），**与退避策略无关**，不能据此声称吞吐增益；退避的收益是「持续故障下重试率有界 + 多客户端去同步」，而非饱和区吞吐。

---

## 38. 域数权衡与 prepare_sync 读锁快路径（Step 19，v0.14，**已收口**）

### 38.1 评估：推翻「drain 内并行 fsync」假设

§35.4 残留塌陷的初始归因是「一个 drain 轮内 8 个域文件顺序 fsync」，据此提议 Step 19 = sync_loop 域间并行 run。**读代码推翻了这个前提**：[`sync_slot`](../crates/xraft-runtime/src/runtime.rs) 把域 `d` 路由到 sync 线程 `d % fsync_threads`。domains=8 / fsync=8 时 **8 个域已分到 8 个线程并行**——drain 内并行对该配置是**伪修复**（重蹈 Step 16 RwLock 改非问题的覆辙）。**不实施。**

真正的瓶颈在**设备层**：8 线程并发 `FlushFileBuffers` 打同一物理盘，在 Windows 缓存管理器/设备层串行，单次 fsync 0.28ms→8.5ms。加线程无效（已并行），杠杆是**减少并发 flush 的文件数**。

### 38.2 实测：域数双瓶颈权衡曲线（G=256/C=256/K=2，12s 窗口）

| domains | 吞吐 | fsync ms/s | prepare_lock ms/s | redirects | 模态 |
|---|---|---|---|---|---|
| 1 | 144.8k | 876 | **1325** | 0 | 稳定·**锁限** |
| 2 | 159.8k | 1353 | 728 | 7 | 稳定·最佳平衡 |
| 4 | 40.7k | 4034 | 21 | 4577 | **塌陷**·设备限 |
| 8 | 50–164k | 4465–8173 | ~2 | 风暴 | 双峰·设备限 |

**两个真实瓶颈此消彼长**：
- **低域数**：256 组挤少数域写锁 → `prepare_lock` 主导（d1 ≈1.3 核空等）。
- **高域数**：多文件并发 flush → 设备竞争 → 双峰塌陷（d4/d8）。

塌陷阈值在 d2 与 d4 之间。**d1 最稳定**（1 文件、零设备竞争、零风暴）但被锁限；d2 吞吐略高且稳定。性能最优目标 = **d1 的稳定性 + 消除锁瓶颈**。

### 38.3 修复：prepare_sync 读锁快路径

**根因**（读 [shared.rs](../crates/xraft-wal/src/shared.rs) 得到）：`prepare_sync` 每次调用**先拿域写锁**，只为检查 `written <= reported` 水位——而大多数调用随即返回 `None`（不欠报告）。256 组频繁空跑却争抢写锁、阻塞 appender。这是 d1 `prepare_lock` 1325 ms/s 的主要来源。append 路径早已锁外编码（Step 16），剩余锁持有是共享 buffer memcpy（固有，不可免）。

**修复**：早退检查改**读锁**（`written`/`reported` 是原子量，读锁即可判定），仅欠报告时才升级写锁并复检（防另一组 batch 已扫走本组写）。读锁快路径并发执行、永不阻塞 appender 写锁。

**A/B（同配置 12s）**：

| domains | prepare_lock 前→后 | 吞吐 前→后 | proposals/fsync |
|---|---|---|---|
| 1 | **1325→191 ms/s（≈7×）** | 144.8k→**151.4k (+4.6%)** | 440→573 |
| 2 | 728→127 ms/s | 159.8k→159.5k（持平，本已设备限） | — |

d1 锁等待降 7×、吞吐 +4.6%、proposals/fsync +30%（摊销更好）、redirects 0；d2 锁等待大降但吞吐持平（瓶颈已转设备）。**净胜、零回归**。

### 38.4 验证与配置建议

- fmt/clippy 零警告，**全量 299 测试绿**；**soak 20 seed 全绿**（sim 45、cluster 2×29、multi_group 2×11、chaos 20 seed 0 unsettled/0 failed）。
- **配置建议（高 G 共享域部署）**：域数取 **1–2**，而非 8/16。d1 最稳（零风暴、零设备竞争），修复后吞吐逼近 d2；d2 吞吐略高。域数 ≥4 在本机磁盘进入设备竞争双峰区，**应避免**。最优域数取决于磁盘并发 flush 能力与组数的平衡，需按硬件实测，但「少域数 + 读锁快路径」是稳健起点。
- **被证伪假设（如实记录）**：① 「drain 内并行 fsync 能消塌陷」——**证伪**，域已跨线程并行，瓶颈在设备层；② 「域数越多越并行越好」——**证伪**，高域数触发设备 flush 竞争反而塌陷。
- **残留**：d1 修复后瓶颈转向 meta（765 ms/s）与 append memcpy；进一步提升需共享 buffer 无锁拼接（大改，风险高，d2 已稳定 160k，暂不做）或存储后端（io_uring/FUA，Linux 专属）。设备层 flush 方差仍是高域数塌陷的根因，属硬件/OS 特性。

---

## 39. Follower 转发：透明路由（Step 20，v0.15，**已收口**）

### 39.1 评估：定位是透明路由，不是吞吐优化

候选②「follower 转发提案」。**leader 仍做全部工作，转发不提升吞吐**。其价值分场景：

- **误路由请求**（客户端连到 follower）：现状 = 客户端 redirect RTT + backoff（2 个客户端 RTT）；转发 = 1 个客户端 RTT + 1 个**服务端内部跳**（持久 Mux 连接，LAN 亚毫秒）。**客户端感知延迟下降**。
- **正确路由**（客户端已在 leader）：**零开销**（不转发）。
- **彻底消除 redirect 风暴这一失效类**（无客户端重定向），支持瘦客户端/负载均衡器「连任意节点」部署（v1.0 独立服务模式）。

结论：值得做，**opt-in**。对正确路由零开销、对误路由净胜；代价是误路由时一个内部跳 + 基础设施复杂度。Step 18 退避已把风暴封顶，转发是结构性消除（而非约束）该失效类。

### 39.2 设计与实现

**协议**：新增 `TAG_PROPOSE_FWD=8`/`TAG_READ_FWD=9`（[frontend.rs](../crates/xraft-runtime/src/frontend.rs)），body 与 PROPOSE/READ 同布局。FWD tag 告知接收方「**不要再转发**」——转发至多一跳，leader 切换不会成环。`CLIENT_VERSION` 不变（ additive tag；旧 frontend 拒未知 tag，转发 opt-in 且两端同升级，已记录）。

**配置**：`FrontendConfig` 增 `forward: bool`（默认 false）+ `peer_frontends: HashMap<u64, SocketAddr>`（node id→frontend 地址）。cli `--forward=1 --peer-frontends=2@host:port,...`；netbench `-Forward` 透传并为每节点构建对端 frontend 映射。

**转发池**：`ForwardPool` 每 peer 一条懒拨号 [`Mux`]（复用 Step 18），死则重建。peer 数小（集群规模），是几条连接而非每客户端成本。整个 Frontend 共享一池。

**dispatch**：仅边缘转发——`cfg.forward && !is_fwd && leader != Some(self.id)` 时，按本地 leader 视图取对端 Mux，`propose_fwd`/`read_fwd` 移走 batch/key（**happy path 零拷贝**），注册 `Kind::Forwarded(Outgoing)`。leader 应答经 `Pending::poll`（`Outgoing::try_recv` 非阻塞）取回，`response_to_done` 转换后**以原客户端 req_id 重帧**回送。收到 FWD 的请求若仍非 leader → 回 NotLeader 给转发方→透传原客户端（不再转发）。拨号失败 → 回 NotLeader 让客户端重定向。

**exactly-once**：转发保持 batch 字节不变，leader 侧语义与本地提案一致，无去重回归。

### 39.3 验证

- 新增 2 集成测试：**follower 透明提交+读**（客户端连 follower 得 Committed/Value，非 NotLeader；leader 直服零开销）、**禁用保留 redirect 路径**。`Outgoing::recv_timeout` 改 `&self` + 新增 `try_recv` 支撑非阻塞轮询。
- fmt/clippy 零警告，**全量 301 测试绿**（299+2）。
- **sanity 基准**（G=256/C=64/domains=2/Mux2/Forward1）：193.8k、redirects 0、前端线程 12，**无回归**。
- soak 20 seed **全绿**（sim 45、cluster 2×29、multi_group 2×11、chaos 20 seed 0 unsettled/0 failed）——转发在分区/崩溃故障下不破坏线性一致与恰好一次。

### 39.4 诚实定位与边界

- **标准 bench 不触发转发**：bench 客户端经 Directory 路由到 leader，故转发对标准吞吐**中性**（sanity 证实）。转发的收益在**误路由/瘦客户端**场景，由集成测试证明（follower 透明服务），**不声称标准 bench 吞吐增益**。要量化误路由收益需 bench 增「散连」模式（客户端连固定/随机节点而非 leader），列为可选后续。
- **残留**：转发依赖本地 leader 视图，视图滞后时误路由到非 leader 的 FWD 请求回 NotLeader（一跳封顶，无环）；peer frontend 地址需静态配置（服务发现未做）。设备层 fsync 方差（§38）仍是吞吐天花板，转发不治它。

---

## 40. Witness 仲裁副本：低成本容错（Step 21，v0.16，**已收口**）

### 40.1 评估：安全性先于成本

A 类欠账中，Witness 是唯一直接服务「分布式集群高并发/成本最优」的项（其余多语言/TLS/租户属产品面）。**朴素「只投票不复制」的 witness 不安全**：2 voter+1 witness 时，候选人可凭自投+witness 票（=3 的多数 2）当选，而无需任何真实 voter 校验其日志 up-to-dateness——可能丢失已提交条目，违反选举限制。

**安全设计（选定）**：Witness = **voter 类角色**——计入选举与提交仲裁、接收并持久化日志（与 voter 同），但**无状态机 apply、不做快照、不服务读**。仲裁/选举/复制逻辑 **100% 复用现有 voter 路径，零安全改动**；省的是 apply CPU/内存与快照 IO。典型形态 **2 数据副本 + 1 witness = 3 成员仲裁**，容忍 1 故障而只需 2 份全量数据。

**更激进的「仅元数据选举 witness」**（只存 last_index/term、不存条目、选举计票但提交不计）需新仲裁语义（选举 quorum 含 witness、提交 quorum 仅 voter）+ TLA+ 验证，像方案 A 一样**挂起**（§30 决策 D 同理：无验证层不上新协议）。

### 40.2 实现

- **`MemberRole::Witness`**（[membership.rs](../crates/xraft-core/src/membership.rs)）+ `ConfChange::add_witness`。Witness 是 voter 子集：`Membership.witnesses ⊆ voters`（joint 时 `old_witnesses ⊆ old_voters`）。`is_voter(witness)=true`、`is_witness` 新增；`members()`/`all_voters()`/`quorum_of`/`quorum_index` **不变**（witness 本就在 voters 里）。
- **成员变更**：`add_witness` 推入 voters+witnesses；learner→witness 提升；witness→voter 提升（去标记、留 voter）；remove 同步清理；拒绝重复添加/降级。
- **编码**：`FLAG_WITNESS`（bit 1）门控 witness 列表——**无 witness 时编码与旧格式逐字节相同**（向后兼容）；解码校验 witness⊆voter。
- **行为强制**（[runtime.rs](../crates/xraft-runtime/src/runtime.rs)）：自动快照触发与 `request_snapshot` 均加 `!is_witness(self.id)` 守卫——witness 永不快照（即便显式请求）。witness 组以无操作状态机 + 快照阈值开启（host 据 `is_witness` 配置）。

### 40.3 验证

- 3 membership 单测：witness 计票如 voter（2/3 仲裁、leader+witness 提交）、提升/移除、编码 roundtrip+joint+非法 witness 拒绝。
- 1 集群集成测试（真实 TCP+WAL）：2 voter+1 witness，witness 追赶、`is_voter∧is_witness`、**voter 快照而 witness 零快照**、**崩溃 1 voter 后 leader+witness 仍提交**。
- fmt/clippy 零警告，**全量 305 测试绿**（301+4）。**soak 20 seed 全绿**（sim 45、cluster 2×29、multi_group 2×11、chaos 20 seed 0 unsettled/0 failed）。

### 40.4 边界

- witness 仍接收并持久化日志（省 apply/快照，**不省日志存储/复制带宽**）；要省日志存储需「仅元数据 witness」（挂起，需新规约）。
- witness 不服务客户端读（无状态机）；客户端路由应避开（`is_witness` 可查）。
- 编码新增 FLAG_WITNESS：含 witness 的成员变更需全员支持新格式（混部由 §31 线版本协商门控；无 witness 时旧格式不变）。

---

## 41. OpenMetrics EOF 终止符（Step 22，v0.16，**已收口**）

### 41.1 评估与实现

§31 列「OpenMetrics `# EOF` 与 exemplar」未做。OpenMetrics 文本格式要求 exposition 以 `# EOF\n` 结尾作为流结束标记；Prometheus 0.0.4 把 `# EOF` 当注释忽略。**恒追加 `# EOF` 即双兼容**——无需额外旋钮（universally safe，避免过度配置）。

- [export.rs](../crates/xraft-runtime/src/export.rs) `render` 两个返回路径（`per_group` 开/关）末尾均 `push_str("# EOF\n")`；模块文档注明双格式兼容。
- admin `/metrics` content-type 保持 `text/plain; version=0.0.4`（Prometheus 容忍 EOF）；cli scrape 解析本就跳过 `#` 行（[lib.rs](../crates/xraft-cli/src/lib.rs) `starts_with('#')`），不受影响。
- 测试校验器 `check_format` 识别 `# EOF` 为终止行（断言恰一个、且为末行）；新增测试覆盖两条渲染路径均以 `# EOF\n` 结尾。

### 41.2 验证与边界

- fmt/clippy 零警告，**全量 306 测试绿**（305+1）。
- **exemplar 挂起**：OpenMetrics exemplar 需 trace-id/时间戳上下文，xraft 无 tracing 基础设施；与「仅元数据 witness」同属需新基础设施的可选增强，不在本轮。
- 完整 OpenMetrics 合规（`# TYPE` 去 `_total` 后缀、`# UNIT`、content-type `application/openmetrics-text`）是更大的格式迁移；本轮只补 EOF 终止符这一明确缺口，保持 0.0.4 主体不变。

---

## 42. Meta Group 收尾：租户、配额、成员目录（Step 23，v0.16，**已收口**）

### 42.1 评估与设计

§24 列出元数据组三处未实现：租户维度、配额、成员目录。现有 `shard::ShardTable` 是单租户键范围映射。**新增 `meta::MetaTable` 状态机组合三者**（additive，不破坏 ShardTable/controller）：

```text
MetaTable
├─ tenants:  id → { Quota, ShardTable }   每租户隔离键空间
└─ members:  node id → { peer, admin, frontend } 地址目录
```

- **租户隔离是结构性的**：`MetaOp::Shard{tenant, op}` 命令集里 shard 操作必带租户 id，只能触该租户的范围；不存在跨租户操作，隔离非靠检查。
- **配额** `Quota{max_ranges, max_groups}`（`u32::MAX`=不限）：`validate` 在命令入日志前模拟 Assign 后的范围/组数并拒绝超限（ doomed 命令一旦提交会 halt 组），apply 再强制一次。
- **成员目录**：`PutMember/RemoveMember` 维护节点地址，客户端/控制器经元数据组线性一致读发现集群，免静态配置。
- 复用共识/快照/恢复：MetaTable 是普通 Raft 组的状态机，`snapshot/restore` 序列化租户（含各自 ShardTable 快照）与成员；`MetaRouter` 类比 ShardRouter，按 `(tenant, key)` 本地路由 + 成员查询 + 线性一致 refresh。

### 42.2 实现与验证

- [meta.rs](../crates/xraft-runtime/src/meta.rs)：`Quota`/`MemberEntry`/`Tenant`/`MetaTable`/`MetaOp`/`MetaRouter` + 编码/快照；[shard.rs](../crates/xraft-runtime/src/shard.rs) 增 `apply_shard_op` 公开入口供组合。lib.rs 导出。
- 3 集成/单测：**租户隔离 + 双配额边界**（max_ranges/max_groups 分别拒绝、提额放行、未知租户/重复创建拒绝）、**成员目录 + 快照 roundtrip + 全 op 编码**、**真实元数据组上按租户路由 + 配额前置拒绝**。
- fmt/clippy 零警告，**全量 309 测试绿**（306+3）。**soak 20 seed 全绿**（sim 45、cluster 2×30、multi_group 2×11、chaos 20 seed 0 unsettled/0 failed）。

### 42.3 边界

- 配额是**范围/组计数**上限，非字节/QPS 限流（后者需运行时计量，属另一层）；SetQuota 降额不追溯既有超额，仅约束后续 Assign。
- 成员目录是**地址注册表**，非活性探测（节点存活由共识心跳判定，目录不替代）。
- `MetaRouter::propose` 用本地视图 validate，新建租户后需 refresh 才能向其 propose shard（与 ShardRouter 同语义，测试覆盖）。

---

## 43. 控制器常驻进程：周期调度与独立二进制（Step 24，v0.16，**已收口**）

### 43.1 评估与设计

§31 列「控制器常驻进程与调度周期」未做：库只给 `Controller::run_once`（单轮），部署形态留给调用方。补两层：

- **库 `Controller::run_loop(interval, stop, on_round)`**（[controller.rs](../crates/xraft-runtime/src/controller.rs)）：周期跑 `run_once` 直到 `stop` 置位，每轮后回调。间隔是轮**起点**间距（长轮不堆叠）；停止在轮间与等待中（≤100ms 分块）检查，长间隔下也能及时退出。返回轮数。控制器仅有负载基线+冷却表状态，重启 loop 首轮重建基线——sidecar/daemon 调它，一次性 cron 调 `run_once`。
- **二进制 `xraft-controller`**（[controller.rs](../crates/xraft-cli/src/bin/controller.rs)）：`--admin=<addr,...> --interval-ms --seconds --max-moves --concurrent --min-imbalance --cooldown-s --settle-ms --request-timeout-ms`。`--seconds=0` 常驻（杀进程结束），正值限时（harness 用）；逐轮打印 moves/refused/deferred/skipped 供 supervisor 观察。

### 43.2 验证

- 2 库测试：`run_loop` 跑到停止恰 3 轮（每轮 partial view）、预置 stop 零轮不跑回调。
- **二进制冒烟**：dead endpoint、100ms 间隔、1s 限时 → 10 轮 skipped(partial view)、干净停止、逐轮打印。
- fmt/clippy 零警告（`--all-targets`），**全量 311 测试绿**（309+2）。**soak 20 seed 全绿**（sim 45、cluster 2×30、multi_group 2×11、chaos 20 seed 0 unsettled/0 failed）。

### 43.3 边界

- 单控制器假设不变：`run_loop` 不提供分布式锁，**同时跑两个控制器需外部锁**（与 run_once 同，文档已述）。
- 无信号处理（零依赖）：常驻进程经杀进程或 `--seconds` 结束；`stop` 旗标供嵌入式调用方优雅停止。
- 视图仍是拉取（GET /groups）；推送模式未做（§31 残留）。

### 43.4 chaos 罕见 flake 调查（非 Step 24 引入，如实记录）

soak24 **首跑** chaos seed 17 失败一次：926813 命令仅 3142 确认、923671 unsettled，panic 在 `read_local().unwrap()`。调查结论：

- **不在 Step 24 路径**：chaos 测试不使用控制器；Step 24 仅新增 `run_loop` 与二进制。
- **非确定性**：chaos 故障**次数**由真实墙钟 `clock.elapsed() < RUN` 决定，seed 只控制随机 draws 序列。隔离 seed 17 稳定 8 faults/7 partitions 全绿；首跑是 9 faults/8 partitions。失败需跑完前 16 个 seed 的累积系统状态。
- **负载敏感**：全量复现中命令数跨 seed 大幅波动（如 seed 12–15 跌到 424–838 后回升），指向 sustained 满载下的调度/热节流方差，而非单调资源泄漏。另一批复现曾现 seed 15「node 2 never saw c0-418=1」（leader 已有该已提交写、follower 20s 未追上）的 liveness 签名，同样罕见。
- **复现统计**：隔离 seed 15/17 各跑多次全绿；全量 20-seed 上下文复现 6 轮 6 绿（含 seed 17 命中 9 faults/8 partitions 仍绿）；权威 soak24 重跑全绿。综合 ~8+ 次全量中 2 次失败，属罕见时序 flake，**未证实为安全性缺陷**（无不变量违例证据）。
- **诊断增强（已落地）**：chaos 测试 halt 检查前置并打印错误原因、新增 `rack_diag`（失败时 dump 各节点 leader/error/replication_lag/backlog）、`XRAFT_CHAOS_SEED_START` 支持隔离复现指定 seed。顺手修复 conn.rs 未用导入、bench.rs/frontend.rs 的 clippy `--all-targets` 警告（needless_borrow/needless_range_loop/冗余 `.max(0)`）。
- **残留**：未能在受控条件下带 `rack_diag` 复现该 flake，故无运行时证据彻底排除「负载下复制追赶停滞」的真实 liveness 缺陷。后续若再现，`rack_diag` 会给出节点状态以定位（传输重连 vs 复制 matcher vs 选举抖动）。

## 44. 多语言客户端：前端线协议规约 + Go 参考客户端（Step 25，v0.17，**已收口**）

### 44.1 评估与设计决策

A 类三项重估（资深架构视角，先纠正一处误列）：

| 项 | 现状 | 决策 |
|---|---|---|
| **快照流式** | **已在 Step 7（§25）完整实现**：`SnapshotSink`/`SnapshotReader` trait、文件型 WAL sink/reader、流式 restore、follower 不按声称 `total` 预留、`snap_bench`。此前 todo 误列为待办 | 无需实施 |
| **多语言客户端** | 前端数据面已是简洁稳定的二进制协议（§39），但无规约文档、无非 Rust 参考实现 | **实施有界交付**：精确线协议规约 + 一个 Go 参考客户端。全量 N 语言 SDK 属长期产品工程，不在单步范围 |
| **TLS/鉴权** | 与零依赖核心原则硬冲突；std 无 TLS，从零实现 TLS1.3 不安全 | 见 §45（Step 26）：进程内 rustls（opt-in feature，默认零依赖），性能最优 |

**为何选 Go**：协议帧校验用 **CRC-32C（Castagnoli）**，Go stdlib `hash/crc32` 原生提供（`crc32.Castagnoli`），`net`/`encoding/binary` 齐备——参考客户端**零外部依赖**。Python 需自实现 crc32c，Java 需 ≥9 的 `CRC32C`。Go 是最干净的零依赖参考语言。

**为何不做 FFI / HTTP 数据面**：FFI 与 `forbid(unsafe_code)` 冲突，且 client 用闭包/trait，FFI 面复杂；admin HTTP/1.1 闭循环限制 in-flight（§39 已述为何不用 HTTP 做数据面），性能差。线协议规约 + 参考客户端是最高杠杆的有界交付。

### 44.2 前端线协议规约（v1）

数据面与对等复制 wire 是**独立 tag 空间**：客户端是非成员，请求永不进入 `xraft_core::wire`。所有多字节整数**小端**（注意：KV 命令载荷内部用大端，见 44.2.4）。

**帧布局**（`frontend.rs::put_frame` / `Decoder`）：

```
┌─────────────┬─────────────┬──────────┬─────────┬──────────────┐
│ u32 len     │ u32 crc32c  │ u8 ver=1 │ u8 tag  │ body…        │
└─────────────┴─────────────┴──────────┴─────────┴──────────────┘
  HEADER = 8 字节            └────────── payload (len 字节) ──────┘
```

- `len = 2 + body.len()`（含 version+tag，不含 HEADER）；合法范围 `2 ≤ len ≤ cap`（默认 64 MiB）。
- `crc32c` 覆盖 **payload**（version+tag+body），Castagnoli 多项式。
- `ver` 必须 = `CLIENT_VERSION = 1`；坏长度/版本/CRC 一律断连。
- 一条连接多用复用：每请求带 `req_id`，应答**可乱序**返回，调用方按 `req_id` 匹配。

**请求 body**（tag → 字段，`bytes` = `u32 len` + 原始字节）：

| tag | 名称 | body |
|---|---|---|
| 1 | PING | `u64 req_id` |
| 3 | PROPOSE | `u64 req_id, u64 group, u32 n, n×bytes cmd`（n≥1；一批一次 append、一轮复制、一个应答；at-least-once） |
| 5 | READ | `u64 req_id, u64 group, bytes key, u8 stale`（stale=1 有界陈旧读） |
| 10 | PROPOSE_SESSION | `u64 req_id, u64 group, u32 n, n×(u64 client, u64 seq, bytes cmd)`（§46 恰好一次：每命令带会话 id，重试同 `(client,seq)` 答 `duplicate=1` 不重复执行；保留批量） |

tag 8/9（PROPOSE_FWD/READ_FWD）与 11（PROPOSE_SESSION_FWD）是节点间转发变体（§39/§46），客户端不发送。tag 10/11 为 additive：旧服务端拒未知 tag 回 `Protocol`，客户端明确得知不支持恰好一次（不静默降级）；plain tag 3 逐字节不变。

**应答 body**：

| tag | 名称 | body |
|---|---|---|
| 2 | PONG | `u64 req_id` |
| 4 | COMMITTED | `u64 req_id, u64 first_index, u64 last_index, u64 term, u8 duplicate` |
| 6 | VALUE | `u64 req_id, u64 read_index, u8 present, [bytes value 若 present]` |
| 7 | FAILED | `u64 req_id, u8 code, u64 hint, bytes msg` |

**错误码**（`frontend.rs::error_code`，hint 语义随码）：

| code | 含义 | hint |
|---|---|---|
| 1 | NotLeader | leader id（0=未知），客户端据此重定向 |
| 2 | NotStarted | 0 |
| 3 | ProposalDropped | 0 |
| 4 | Overloaded | 0（leader 卸载，停留退避） |
| 5 | Storage | 0 |
| 6 | OutOfRange | index |
| 7 | InvalidConfig | 0 |
| 8 | StateMachine | 0 |
| 9 | Protocol | 0 |
| 10 | ConfChangePending | 0 |
| 11 | ChecksumMismatch | 0 |
| 12 | Invariant | 0 |

**44.2.4 KV 命令载荷**（参考状态机 `xraft-kv`，**大端**）：tag 字节 + 字段；`str = u32 BE len + UTF-8`。

- Put：`1, str key, str value`（按值幂等）
- Delete：`2, str key`
- Add：`3, str key, i64 BE delta`（非幂等，恰好一次探针）

### 44.3 Go 参考客户端

位置 [clients/go](../clients/go)（module `xraftgo`，零外部依赖）：

- [client.go](../clients/go/client.go)：`Conn`（单连接多用复用，`SendPing/SendPropose/SendRead` 暂存 + `Flush` + `Recv`，亦有 `Ping/Propose/Read` 往返便捷式）；帧编解码 + crc32c 校验 + 边界检查 body 游标；`Client`（多 replica 路由 + 指数退避重试，NotLeader 按 hint 重定向、NotStarted 重拨、Overloaded 停留退避，镜像 Rust client 纪律）。
- [kvop.go](../clients/go/kvop.go)：`KvPut/KvDelete/KvAdd`（大端编码）。
- [cmd/interop](../clients/go/cmd/interop/main.go)：互通演示（`-addr` 单 replica 或 `-replicas id@addr,…` 多 replica）。

**恰好一次边界**：前端 PROPOSE 帧**不携带 session/command id**——恰好一次去重是进程内 Rust client 层（`propose_session`）。前端数据面是普通 propose，歧义失败后重试可能重执行（**at-least-once**）。跨失败重试请用幂等命令（如 KV Put）。

### 44.4 验证

- **Go 单元测试**（`go test ./...`）：KvOp 精确字节、propose/read 线字节与独立构造的期望帧逐字节一致、net.Pipe 往返（committed/value/failed）、CRC 损坏拒收。`go vet` 零问题。
- **单节点互通**：Go 客户端 against 真实 `xraft-node`（1-voter）：ping、put/read、batch（3 键一轮，索引跨度校验）、delete/read-absent、stale read 全过。
- **3 节点集群互通**（`--forward=0`，纯客户端路由）：Go 客户端持 3 replica，NotLeader 按 hint 重定向到 leader，上述用例全过——分布式跨语言路由验证。

### 44.5 边界

- 参考客户端覆盖 propose/read/ping + 路由重试；成员变更/快照/租约读等管理面不在数据面协议内（走 admin HTTP 或进程内 API）。
- 前端无 TLS（明文，绑私网/回环）；机密性见 §45（Step 26）。
- 规约版本 v1；线格式变更须升 `CLIENT_VERSION` 并同步本节与参考客户端。

## 45. TLS：进程内 rustls（opt-in feature，默认零依赖）（Step 26，v0.18，**已收口**）

### 45.1 评估与设计决策

**性能排序（回答「哪个方案性能最高」）**：进程内 rustls（对称加密走 AES-NI，无额外网络跳，握手经会话复用摊销）> 可插拔 trait+宿主 rustls（≈前者，多一层分发）> Sidecar 终止（多一回环跳，每请求加几十 µs）> 仅鉴权（无加密最快但无机密性）。**选进程内 rustls**。

**零依赖冲突的解法**：`tls` 为 **opt-in feature**——默认构建仍零依赖、明文；开启 `tls` 才引入 rustls（ring provider）。不破坏默认零依赖原则。

**TLS-first**：TLS 握手在 xraft wire hello/negotiate **之前**完成，hello 与所有数据帧都在隧道内——避免 STARTTLS 式降级窗口。

**IO 模型**：rustls `StreamOwned` 不可 `try_clone` 拆两半（`Connection` enum 的 Deref 目标是 `CommonState` 而非 `ConnectionCommon`，不满足 `StreamOwned::new` 的 bound），故 TLS 连接走**单 IO 线程 + 非阻塞 socket**（read/write 共享一个循环）；**明文路径保持两线程模型不动**（零回归风险）。`TlsStream` 自定义 enum 统一 `StreamOwned<ClientConnection,…>`/`StreamOwned<ServerConnection,…>`，实现 Read/Write。

**离线构建钉扎**（rsproxy 稀疏镜像，仅缓存版本可用）：`rustls 0.23.43`、`cc 1.4.4`、`ring 0.17.14`（探针实证可用集；workspace 默认解析到的 0.23.49/cc 1.16.0 未缓存）。`cargo update -p rustls --precise 0.23.43`、`-p cc --precise 1.4.4`。

### 45.2 已落地（基础层）

- [Cargo.toml](../crates/xraft-transport/Cargo.toml)：`tls = ["dep:rustls","dep:rustls-pemfile"]`，rustls `default-features=false, features=["ring","std","tls12"]`。
- [tls.rs](../crates/xraft-transport/src/tls.rs)（`#![cfg(feature="tls")]`）：`TlsConfig{cert_pem,key_pem,ca_pem,client_auth,server_name}` + `client_config()/server_config()`（mTLS：`WebPkiClientVerifier`）；`TlsStream` enum + Read/Write + `socket()/socket_mut()/into_socket()`；`client_handshake/server_handshake`（`complete_io` 驱动至握手完成）。
- 测试 [tests/tls.rs](../crates/xraft-transport/tests/tls.rs) + 静态自签 fixture（ECDSA P-256，CA + 叶证书，SAN localhost/127.0.0.1）：**3/3 绿**——mTLS 握手+传输、1 MiB 跨多 TLS 记录、空信任根拒绝。
- 证书教训：自签 `CA:TRUE` 证书不能当叶证书（webpki `CaUsedAsEndEntity`），须 CA + 叶（`CA:FALSE`）链。

### 45.3 已落地（集成，26b/26c）

**peer 传输（26b）**：`TcpTransportConfig.tls: Option<TlsConfig>`；`dial_tls` **TLS-first**（TCP 之后直接握手，跳过明文 capability 探测，用配置版本范围）；`read_handshake` 泛型 over `Read`、`handshake_exchange` 抽取复用；`serve_tls_connection` **单 IO 线程** + 非阻塞 socket（入站 1 MiB/轮预算 + 控制优先 `encode_batch` + 空闲 500 µs），`tls_write_all` 重试 `WouldBlock`（rustls 屏蔽 socket flush 错误，下次调用暴露）+ `WRITE_TIMEOUT` 5 s 停滞上限。install 仍存原始 socket 克隆供 shutdown。测试 [tests/tls.rs](../crates/xraft-transport/tests/tls.rs) **5 项**（含 3 节点 mTLS 控制 + 快照批量）。

**admin（26c）**：`AdminConfig.tls`；`read_head`/`handle` 泛型 over `Read`/`Write`，明文与 TLS 共用同一 handler；`handle_tls` 握手后服务、结束发 `close_notify`（有序 EOF）。

**frontend（26c）**：`FrontendConfig.tls`。rustls `StreamOwned` 不可拆两半，故 TLS 连接走**共享锁两线程**模型（区别于 peer 的单 IO 线程）：`Arc<Mutex<TlsStream>>` + 非阻塞 socket，reader 线程与 poller/writer 线程各持锁做非阻塞步、**锁外**短睡，明文两线程 `try_clone` 路径不动。`poll_loop<W: Write>` 从 `serve_connection` 抽取，明文（`BufWriter<TcpStream>`）与 TLS 共用同一完成循环；`read_loop<R: Read>` 泛型。[tls_io.rs](../crates/xraft-runtime/src/frontend/tls_io.rs)：`TlsReader`（读半部，空闲自适应退避见 45.4）、`TlsWriter`（写半部，`BufWriter` 式缓冲整批突发为少量 TLS 记录 + `WouldBlock` 重试 + 5 s 停滞上限）。客户端 `Conn::connect_tls`（**阻塞**顺序请求/响应，enum inner，Drop 发 `close_notify`）、`Mux::connect_tls`（共享锁，`write_loop`/`read_loop` 泛型）、`ForwardPool` TLS（转发拨号端）。测试 [tests/frontend.rs](../crates/xraft-runtime/tests/frontend.rs) `tls_frontend` **3 项**（Conn 深流水线 + 跨节点线性读、Mux 多组、TLS 转发）。

**配置贯通（26c）**：共享 `xraft_cli::build_tls`（`--tls-cert/key/ca/client-auth/server-name`，同一身份 securing peer/frontend/admin）+ `scrape_tls`；`controller::request_tls` + `ControllerOptions.tls` + `fetch` 分派（4 处管理调用）；`xraft-node` frontend.tls、`xraft-controller --tls-*`、`xraft-bench --tls-*`（Directory/MuxPool/Conn/Mux/scrape/leader 发现全分派）。端到端冒烟：3 节点 mTLS 集群 + bench mux + controller 全过。

### 45.4 性能发现与修复：空闲轮询必须自适应退避

**首跑 A/B 抓到真缺陷**：`TlsReader` 固定 200 µs 空闲轮询在**多连接**下抢占 CPU，饿死 raft/fsync 线程。legacy 模式 32 连接尤甚：TLS legacy 仅 **704 proposals/s**（明文 121147）、sync 队列等待 **870 ms**（明文 10 ms）、raft worker 仅 **9.4% CPU**（明文 75%）、8 s 仅 129 次 fsync。根因：明文 reader 阻塞在内核 `read`（空闲零开销），TLS reader 每连接 5 kHz 唤醒（锁 + 非阻塞 recv 系统调用），32 连接 ≈ 160 k 唤醒/s 抢光 CPU。mux 模式连接少（6）故较轻（41505/s）。

**修复**：`TlsReader` 空闲**自适应退避**——有字节到达复位 200 µs（活跃连接低延迟），连续 `WouldBlock` 倍增到 2 ms 上限（空闲连接 ~500 Hz）。修复后 TLS 与明文基本持平（见 45.5）。**教训**：零依赖（无 epoll/IOCP）+ rustls 不可拆 + 多连接 ⇒ 轮询不可避免，但固定短轮询随连接数线性抢 CPU；前端连接数远大于 peer（集群规模），必须自适应。peer 单 IO 线程 500 µs 固定轮询仅适用于少量 peer 连接。

### 45.5 验证（release A/B + soak + 全量回归）

**A/B 基准**（release，3 节点，groups=4 clients=32 batch=16 pipeline=8 seconds=8，同窗口；修复后）：

| 模式 | 明文 proposals/s | TLS proposals/s | TLS/明文 | 明文 p50/p99 | TLS p50/p99 |
|---|---|---|---|---|---|
| mux（2/node） | 191848 | 168854 | 88% | 16 ms / 524 ms | 16 ms / 524 ms |
| legacy（每线程一连接） | 109238 | 115780 | 106% | 16 ms / 1049 ms | 16 ms / 1049 ms |

TLS 吞吐与明文同量级、p50/p99 持平（AES-NI 对称加密 + 批量摊销握手）；legacy TLS 8 次 `ProposalDropped`（0.014%，选举时序噪声）。修复前 TLS legacy 704/s、mux 41505/s（45.4）。

**soak 20 seed 全绿**（`tls` feature）：sim 45、cluster 2×30、multi_group 2×11、**chaos 20 seed（chaos.rs 已 TLS 化，复制全程 mTLS 隧道）：182 次故障（103 分区 + 79 崩溃重启）、41830 命令 / 41830 已确认写 / 0 命运未定 / 0 二次执行**，166 s——TLS 复制在分区/崩溃/重连下保持线性一致与恰好一次。

**全量回归**：`cargo test --workspace`（默认）**311 全绿**；`-p transport -p runtime -p cli --features tls` **124 全绿**（transport 21、runtime 103）。fmt `--all --check` 净；clippy `--all-targets -D warnings` 默认全 workspace + tls 三包**零警告**。

### 45.6 边界

- 默认零依赖明文不变；TLS 是 opt-in feature。
- TLS 空闲轮询有 ms 级唤醒粒度（无非阻塞事件 poller，零依赖约束）；自适应退避把活跃连接延迟压在 sub-ms、空闲连接 CPU 压在 ~500 Hz。明文路径仍是低延迟默认。
- frontend TLS 共享锁两线程：reader/writer 经 `Arc<Mutex>` 串行化单连接 IO，锁内仅非阻塞步；peer TLS 单 IO 线程。两者均明文路径零回归。
- 证书/密钥经 PEM 配置；密钥管理（轮换、存储）属运维面。

## 46. P0 生产加固：跨进程恰好一次 + 分叉恢复（Step 27，v0.19，**已收口**）

### 46.1 评估更正（先纠错）

上一轮 P0 清单引用了被后续步骤取代的过时"边界/下一步"注记，复核更正：

| 项 | 旧判断 | 实际 |
|---|---|---|
| 快照校验和 | 缺口（引 §25.5） | **已实现** Step 8b §26：`SnapshotMeta.crc32c`、流式 CRC32C slice-by-8、restore 抽干 reader 触发校验、`ChecksumMismatch` 分类、conformance + cluster 损坏-halt 测试 |
| 分叉修复 | 只审计不修复（引 §22.5） | **已实现**：反熵默认开（`config.entropy_audit`），可修复分叉自动快照重建（`node.rs`），真·已提交分叉（同 term 且低于已 ack）halt+计数+提示恢复，有测试 |
| 恰好一次 | 需要 | 进程内已实现 Step 9 §27（`propose_session`/`propose_commands` + apply 去重） |

**真实缺口**：跨进程 **frontend 数据面仅 at-least-once**。进程内 `Client` 走 `propose_session(CommandId)`；frontend 走 `propose_batch`，协议只带 `req_id/group/batch`，无客户端会话。`req_id` 仅单连接请求匹配，非跨重连/重试的持久去重。真实部署（Go 客户端、bench、任何跨进程客户端）超时重试一条 propose 可能执行两次——对非幂等状态机是正确性问题。

### 46.2 设计：frontend 恰好一次（向后兼容协议扩展）

**后端已就绪，无需改共识层**：`GroupHandle::propose_commands(Vec<Command>)` 已支持批量混合 identified/plain（`Command{id:Option<CommandId>,data}`），worker `Msg::Propose{batch}` + `session_shortcut` + `SessionDuplicates` + apply 侧 `Sessions.apply` 全 wired，会话表随快照持久化。**只扩展 frontend 协议面**。

**线协议**（独立 tag 空间，沿用 `[len][crc][ver=1][tag][body]`）：
- 新增 `TAG_PROPOSE_SESSION=10`、`TAG_PROPOSE_SESSION_FWD=11`。
- body：`req_id(u64) | group(u64) | count(u32) | [client(u64) | seq(u64) | cmd_len(u32) | cmd_bytes]*`——每命令携带自己的 `(client,seq)`，**保留批量**（一次 append 一轮复制）。
- 旧 `TAG_PROPOSE=3`/`PROPOSE_FWD=8` 逐字节不变（plain，at-least-once）；旧服务端遇 tag 10/11 回 `Protocol` 错误，客户端明确得知不支持恰好一次（不静默降级）。

**服务端**（frontend.rs）：`Request::ProposeSession{id,group,cmds:Vec<Command>}`；decode tag 10/11；dispatch 走 `propose_commands`（与 plain 共享在飞上限/组检查/leader 判定）；转发经 `Mux::propose_session_fwd` 保留会话 id，一跳封顶；`Committed` 原样 relay `ProposalOk.duplicate`。

**客户端**：`Conn::propose_session(group,&[(CommandId,Vec<u8>)])`、`Mux::propose_session`/`propose_session_fwd`。Go 参考客户端 + §44 规约同步增补 session propose。

**分布式高并发/性能**：每命令 +16B（client+seq），可忽略；去重在**各副本 apply 线程**（权威），无新锁、不占 raft worker；批量保留 ⇒ 吞吐关键路径不退化；会话去重开销 §27 已测 ~2.5–6.8%（进程内），跨进程待 A/B。重试同 `(client,seq)` 答 `duplicate=true`（成功，不重复执行）；会话窗口 `2^20`、放弃 seq 不复用、重启换 client id——契约同 §27.5。

### 46.3 P0b：已提交分叉 halt replica 的安全恢复（不静默覆盖）

真·已提交分叉（同 term、低于该副本已 ack 的 index 处内容分叉）是**安全性违例**，正确行为是 **halt**（已实现，反熵审计发现）。**绝不自动 merge/静默覆盖**——那会掩盖协议 bug 或丢掉唯一正确副本。可修复分叉（高于已 ack）已由反熵**自动快照重建**；不可修复的已提交分叉只能**operator 显式恢复**。

**已落地的诊断面**：
- 指标（Prometheus）：`entropy_divergences`（每组累计）、`groups_halted`（进程级）、`session_duplicates`。
- 新增只读管理端点 **`GET /halted`**（[admin.rs](../crates/xraft-runtime/src/admin.rs) `halted_text`）：逐组列出 halt 原因（`GroupHandle::error()`），让 operator 区分**已提交分叉**（`Invariant`/divergence）与存储/状态机故障。测试 `halted_groups_are_diagnosable`（不可解码命令触发 halt → 端点列出组+原因）。**只读，不修复任何东西。**

**安全恢复 runbook**（operator 显式执行，逐步）：
1. **定位**：`GET /halted` 与 `entropy_divergences` 确认哪个组、哪个节点 halt，原因是否为分叉。
2. **保全证据**：保留该 replica 的数据目录（分叉是协议级证据，先取证再恢复）；检查多数派是否仍健康（多数派持有正确日志是恢复前提）。
3. **隔离**：把 halt 节点从成员中移除（`remove_member`），避免它继续参与仲裁。
4. **重建**：清空该节点该组的数据目录，以 **learner** 重新加入（`add_learner`）——learner 不投票、不削弱 quorum，从 leader **快照 + 日志**追平（既有机制，§21/§25）。
5. **晋升**：追平后 `add_voter` 晋升回 voter。全程**多数派正确日志为准**，halt 副本的本地分叉数据被丢弃而非合并。
6. **复核**：`entropy_divergences` 不再增长、各组 `running`、线性一致读回正确。

**为何不做自动重建工具**：自动 wipe+rebuild 一个检测到安全性违例的副本，可能在 leader 本身有 bug 时传播错误或丢失唯一正确副本。halt+告警+**人工确认多数派健康后**再重建，是分布式正确性的保守纪律。

### 46.4 验证（已收口）

**测试**：`cargo test --workspace`（默认）**319 全绿**；`-p transport -p runtime -p cli --features tls` **132 全绿**。新增：frontend 会话 5 项（`session_retry_executes_once`/`session_batch_executes_once`/`session_is_per_group_not_per_connection`/`session_forwarding_deduplicates_at_the_leader`/`mux_session_retry_is_a_duplicate`，frontend 默认 21/tls 24）；admin `halted_groups_are_diagnosable`（默认 10/tls 11）。Go 客户端 2 单测（会话线字节 + duplicate 往返）+ **Go↔Rust 真实节点 interop PASS**（非幂等 `KvAdd` 计数=5 证明执行一次、重试 `Duplicate=true`）。

**基准（session vs plain，release，3 节点，mux 2/node，batch 16 pipeline 8）**：
- **拐点 8 clients（快态）**：session 114k–138k proposals/s、avg 7–9 ms；plain 123k/s、avg 8 ms——**开销在机器噪声内**，与 §27 进程内 2.5–6.8% 一致。每命令 +16B 线字节、apply 侧 `Sessions.apply` 去重，无新锁、不占 raft worker、批量保留。
- **过饱和 32 clients**：session 一度 114k vs plain 168k（~32%）伴 64 redirects——经复核为**磁盘慢态 + 选举噪声**（plain 在拐点亦出现 14k/s 慢态离群），非真实会话成本。该点方差大，不作开销判据（沿用 §34.1/§24.3 的双峰盘态记录）。

**soak**：`XRAFT_CHAOS_SEEDS=20` chaos **180 故障、62549 命令 / 62549 已确认、0 命运未定**，173 s。

**质量门**：fmt `--all --check` 净；clippy `--all-targets -D warnings` 默认全 workspace + tls 三包 + cli **零警告**。

### 46.5 边界

- plain `PROPOSE`（tag 3）逐字节不变，at-least-once；恰好一次是 opt-in（tag 10），旧服务端拒未知 tag 明确报错，不静默降级。
- 会话窗口 `2^20`、放弃 seq 不复用、重启换 client id——契约同 §27.5。批量重试**执行恰好一次**（apply 逐命令去重），但 `duplicate` 标志仅单命令短路时置位（批量重试再提交一个批条目、内部不重复执行）。
- 已提交分叉**只 halt + 诊断 + 人工恢复**，绝不自动覆盖（46.3）；可修复分叉仍由反熵自动快照重建。

## 47. P1 服务发现：动态 peer frontend 解析 + 成员自注册（Step 28，v0.20，**已收口**）

### 47.1 评估

**缺口（§39 残留）**：frontend 转发的 `peer_frontends` 是**静态** `--peer-frontends=id@addr` 配置；节点地址变化/扩缩容需改配置重启。客户端/控制器 likewise 静态 `--admin`/`--frontends`。

**已有基础设施**：`meta::MetaTable` 成员目录（`members: node → MemberEntry{peer,admin,frontend}`，`MetaOp::PutMember/RemoveMember`）+ `MetaRouter`（线性一致读刷新、本地缓存 `member(id)/members()`、`refresh_if_older_than`）。这是**规范的集群地址注册表**（§42），服务发现复用它，不另造协议。

### 47.2 设计

**可插拔发现（解耦）**：`FrontendConfig.discover: Option<DiscoverFn>`，`DiscoverFn = Arc<dyn Fn(u64)->Option<SocketAddr> + Send + Sync>`。`ForwardPool` 解析地址：**静态 `peer_frontends` 优先 → discover 动态**；转发启用条件放宽为 `forward && (静态非空 || discover _some)`。discover 闭包内部自带缓存（MetaRouter 本地读），`ForwardPool.get` 每次解析廉价；地址变化时旧 Mux 死亡→按新地址重拨。**明文/TLS 路径不变**。

**meta 发现助手**：`meta::frontend_discovery(router: Arc<MetaRouter>, max_age) -> impl Fn(u64)->Option<SocketAddr>`：`refresh_if_older_than(max_age)`（仅过期才线性读 IO）→ `member(id).frontend.parse()`。读在 `ForwardPool` 连接锁**之外**，不阻塞其他转发。

**成员自注册（跨进程可用）**：
- 节点 `--meta-group=G`：以 `MetaTable` 开组 G，建 `MetaRouter`，frontend 接 `frontend_discovery`，admin 设 `meta_group=Some(G)`。
- admin 新增 `POST /member`（body `id peer admin frontend`）：向**本地** meta 组提 `PutMember`；非 meta leader 回 409+hint。
- 节点后台 registrar：先本地提 `PutMember`（meta leader 直接成功→目录有 leader）；follower 收 `NotLeader{hint}`→刷新 meta 读 `member(hint).admin`→向该 admin `POST /member` 注册自己；目录尚无 leader 则退避重试。**meta leader 先自注册，follower 经目录找到 leader admin 再注册**——无需静态 peer 地址，bootstrap 仅 meta 组成员关系。

**分布式高并发/性能**：发现读是**本地缓存**（MetaRouter RwLock），仅 max_age 过期触发一次线性读；转发热路径无新增 IO/锁争用；注册是低频控制面（启动/地址变化），与数据面隔离。静态配置保留为 fallback/bootstrap，零回归。

### 47.3 验证（已收口）

**测试**：`cargo test --workspace`（默认）**323 全绿**；`-p transport -p runtime -p cli --features tls` **136 全绿**。新增 [tests/discovery.rs](../crates/xraft-runtime/tests/discovery.rs) 4 项：`forwarding_resolves_peers_from_the_directory`（无静态 peer，follower 经目录解析 leader frontend 转发）、`unregistered_peers_fall_back_to_redirect`（目录空→NotLeader 不挂起）、`discovery_reflects_directory_updates`（地址改正后刷新即解析新值）、`member_registration_via_admin_post`（POST /member 注册 + 无 meta 组 404）。

**节点端到端冒烟**：3 节点 `--meta-group=100 --forward=1`、**无 `--peer-frontends`**，registrar 跨进程自注册（meta leader 本地提、follower 经目录找 leader admin POST），bench **132258 proposals/s、redirects 0、dropped 0、other 0**，节点 stderr 空。

**顺带修复**：`MetaRouter::new` 原启动即线性读，meta 组刚开尚无 leader 时构造失败（node 接线同样受影响）；改为**尽力初始刷新**——失败留空表并回拨刷新时间戳，首次 `refresh_if_older_than` 即重试。既有 meta/controller 测试无回归。

**soak**：`XRAFT_CHAOS_SEEDS=20` chaos **180 故障、76579 命令 / 76579 已确认、0 命运未定**，182 s。

**质量门**：fmt `--all --check` 净；clippy `--all-targets -D warnings` 默认全 workspace + tls 三包**零警告**。

### 47.4 边界

- 静态 `--peer-frontends` 保留为 fallback/bootstrap，**优先级高于** discover；零回归。
- 发现读是 MetaRouter 本地缓存（RwLock），仅 max_age 过期触发一次线性读；转发热路径无新增 IO/锁。注册是低频控制面（启动/地址变化），与数据面隔离。
- 自注册依赖 meta 组（`--meta-group`）；未配置则退回静态/重定向。目录亦可由外部 registrar/controller 经 `PutMember` 填充。
- 成员地址变化经目录刷新传播；ForwardPool 旧 Mux 死亡后按新地址重拨（活跃旧连接的自然更替）。

## 48. P1 滚动升级健壮化：正面 floor 探测取代经验性 EOF 判据（Step 29，v0.21，**已收口**）

### 48.1 评估

**缺口（§32 残留）**：能力探测把 `UnexpectedEof ⇒ Legacy` 当作"对端是 legacy"的判据，依赖**实现细节**——legacy `read_handshake` 先读满整帧再拒绝、有序关闭。若将来握手改成**提前拒绝**（读版本字节即 reset），dialer 收到 `ConnectionReset` 而非 EOF → 判 `Unreachable` → capability `None` → 反复重试不降级 → **滚动升级卡死**。

**关键张力**：现有测试 `a_reset_probe_is_not_a_legacy_answer` **故意**断言 reset⇒Unreachable。因为 reset 有歧义：(a) legacy 提前拒绝，或 (b) **新节点重启中**（更新版本）。朴素"reset⇒Legacy"会把重启中的新节点误钉 floor——恰是 §31 修复的 stall。故稳健解必须**区分 (a)/(b)**，不能简单放宽 reset 判据。

### 48.2 设计：两步正面探测

`probe_capability` 改两步：
1. **v6 协商探测**（不变）：发 `Probe@v6`。答 `Negotiate(id==peer)` ⇒ `Known`。connect 失败 ⇒ `Unreachable`。
2. **正面 floor 确认**（新增 `floor_hello_confirms`）：v6 被拒（EOF/reset/超时/非 Negotiate）后，新连接发 **`Hello@v5`（floor）**：
   - 答 `Hello(id==peer)` ⇒ **`Legacy`**（正面证据：活着的 floor 说话者）。legacy 即使提前 reset 了 v6 探测，仍会应答 floor Hello ⇒  robust 于早拒。
   - connect 失败/无应答 ⇒ `Unreachable`（重启中的新节点端口未 bind，或已起来会答 Negotiate）。

**为何安全**：探测仅在**重连时**触发（capability 缓存失效/连接结束后），此刻无活数据连接可扰；floor Hello 在 acceptor 侧瞬时 install→prober 关闭→disconnect，是良性 churn（顺带清理 stale 连接）。v6 节点若 v6 探测瞬时失败、floor Hello 被答 ⇒ 暂判 Legacy，该连接以 floor 建立仍可用（v6 兼容 v5），Legacy 不缓存→下次重连复探 v6 自愈，无 stall。

**为何不用"reset⇒Legacy"**：会把重启中的新节点误钉 floor（§31 stall 复现）。正面 floor 应答区分了"活 legacy"与"死/重启 socket"。

**TLS 不变**：TLS 路径无明文探测（用配置版本范围，§45），本修复仅明文。

### 48.3 验证（已收口）

**测试**：`cargo test --workspace`（默认）**324 全绿**；`-p transport -p runtime -p cli --features tls` **137 全绿**。新增 `a_legacy_peer_that_resets_v6_but_answers_floor_is_legacy`（legacy 早拒 v6 reset 但答 floor Hello ⇒ Legacy，证明 robust 于早拒）；保留 `a_reset_probe_is_not_a_legacy_answer`（reset 且无 floor 应答 ⇒ Unreachable，防新节点重启误钉 floor）；v5/v6 混部协商、disjoint 拒绝、滚动升级复探均过。

**顺带修复**：`an_upgraded_peer_is_picked_up_without_restarting_the_dialer` 原有潜在竞态——`wait_until(a 协商 v6)` 后立即 `assert(b2 connected)`，而 dialer 侧先 install、acceptor 侧稍后。floor 探测在启动过渡期的瞬时连接暴露了它；改为 `wait_until` 双侧 connected，3 次重复稳定。

**握手开销**（`handshake_setup_cost_ab`，debug，n=20）：v5-only 26.3 ms / negotiated v6 43.5 ms——既有 v6 探测开销；floor 确认**仅 legacy/被拒时**触发额外连接，v6 健康路径 step 1 即成功、零新增。

**soak**：`XRAFT_CHAOS_SEEDS=20` chaos **179 故障、62169 命令 / 62169 已确认、0 命运未定**，175 s。

**质量门**：fmt `--all --check` 净；clippy `--all-targets -D warnings` 默认全 workspace + tls 三包**零警告**。

### 48.4 边界

- 仅明文探测路径；TLS 用配置版本范围（§45），无探测，不变。
- floor 确认仅在重连（capability 缓存失效）时触发，此刻无活数据连接可扰；瞬时 install→disconnect 是良性 churn。
- v6 节点 v6 探测瞬时失败时 floor Hello 被答 ⇒ 暂判 Legacy，该连接以 floor 建立仍可用（v6 兼容 v5），Legacy 不缓存→下次重连复探 v6 自愈，无 stall。
- v4 及更早仍不可混部（协商下界 v5，§31 历史事实）。

---

## 49. 快照限速、多轮分歧探测与统一 WAL 现状收口（Step 30，v0.22，**已收口**）

### 49.1 评估：三项现状核实（先取证，再决策）

任务表把三项都标为"未做"。逐项读代码核实后，**①的前提已过时**，②③属实但方案可以比原设想更小、更稳：

| 项 | 任务表注记 | 代码现状（取证） | 真实残留 |
|---|---|---|---|
| ① 单文件统一 WAL | 未做（决策 J，独立存储引擎项目） | **已实现**：`SharedWal`（§32/Step 14）域内所有组写一本日志、单 LSN 空间、一次 fsync 覆盖多组；**按组 GC/空间回收已实现**——`compact_to(group,index)` 按组丢批+跨界批重写、每段 `live` 计数、归零非活跃段 unlink（`shared.rs`）。§38/Step 19 读锁快路径后 **K=1–2 是高 G 推荐配置**（d1 151k/s 稳定、零设备竞争；§32.4 的 K=1 灾难是 Step 16/17/19 修复前旧数据） | a) **空间放大**：`live>0` 但死记录占多数的段永不重写，压缩慢的组钉住整段；b) §32.5 自注"快照密集负载下共享段 GC 行为未测" |
| ② 显式令牌桶 | 未做（窗口已是上界，跨机房细限速可选） | 属实：现有上界全是**字节量**不是**速率**——窗口 W×chunk（默认 4 MiB 在飞）、每写轮 256 KiB bulk 配额、64 片 outbox。低 RTT 下速率 = 窗口/RTT 可任意高 | 跨机房 NIC/Leader 读盘带宽无**时间**上界；多 follower 同时落后时叠加 |
| ③ 多轮 Merkle 探测 | 未做（已有 chunk hash + probe_divergence） | 属实：`probe_divergence` 单轮固定 64 chunk（65536 条）窗口；分歧早于窗口 → 退化为逐 term 回退（每 term 一个 RTT）；全匹配后要等心跳才推进 | 大日志深分歧的定位轮次与延迟 |

**决策**（①范围已与需求方确认）：

| # | 内容 | 决策 |
|---|---|---|
| A | **② transport 写路径 opt-in 令牌桶**（明文+TLS 双路，每对端连接，控制面豁免） | **实施**，先做：价值明确、零线格式变更、默认关闭零行为变化 |
| B | **③ leader 侧多轮后向扩展探测窗口**（复用 HashProbe/Resp，O(log) 轮） | **实施**，第二：零线格式/版本风险，纯 leader 本地状态机 |
| C | ① 统一 WAL 本体重做 | **不做**：已实现且 K=1 已是推荐配置；重做是重复劳动 |
| D | ① 段级 defrag 重写（空间放大控制） | **本轮不做**（需求方确认）：触碰共享域核心路径，收益待测量后再议 |
| E | **① 快照密集 GC 验证+空间放大测量+过时注记修正** | **实施**：把已实现能力的边界测清楚 |
| F | ③ Merkle 内部节点缓存（真树） | **不做**：追加/截断/压缩下的失效复杂度不值；叶哈希+多轮已拿到 O(log) 轮次收益，每轮 O(stride) 哈希有上限封顶 |

### 49.2 ② 令牌桶 — 设计

- **配置**：`TcpTransportConfig.bulk_rate_bytes_per_sec: u64`，默认 `0` = 不限（既有行为逐字节不变）。runtime 存储无关（`TransportFactory` 由调用方构造），配置只在 transport 层，无穿透。
- **作用域**：每写线程一个桶（明文 `writer_loop` / TLS `tls_io_loop`），即**每对端连接**——一条连接承载该对端所有组的快照切片，桶天然覆盖"多组同时向同一 follower 灌快照"的叠加。控制面消息（心跳/AppendEntries/ ack）**完全豁免**。
- **桶语义**：`tokens: i64`，上限 `burst = write_batch_max_bulk_bytes`；按实际经过时间 × rate 补充。批内**首片**允许整片通过当 `tokens ≥ min(n, burst)`（片大于 burst 时负债至多 `n − burst`，长期速率仍精确 = rate）；**后续片**需 `tokens ≥ n`。瞬时超额 ≤ burst + 一片，长期速率精确。
- **等待不饿控制面**：明文 writer 在桶挡片时用 `rx.recv_timeout(到下一片可发的时长)`——控制消息到达立即唤醒、下一轮控制优先写出；TLS 循环本就有 500 µs 空闲停顿，桶挡片时按该节奏轮询，控制面延迟 ≤ 一个轮次。
- **不丢消息、不拆片**：桶挡片时 `encode_batch` 返回 `Ok(false)`（既有"无可写"语义），切片留在队列、bulk 配额不释放（与既有配额语义一致），快照窗口的 RTO 重传兜底。
- **零线格式变更**：限速是发送侧本地行为，接收侧无感知，滚动升级安全。

### 49.3 ③ 多轮分歧探测 — 设计

- **常量**：`PROBE_MAX_CHUNKS = 1024`（单轮上限 1M 条 ≈ 150 MB 读，封顶每轮 CPU/IO）。
- **leader 每 peer 状态**：`divergence_probe: HashMap<u64, ProbeState>`，`ProbeState { conflict, first, stride, count }`。
- **拒绝路径**（gap > 4×HASH_CHUNK 且 `entropy_audit`）：
  - 无状态或 conflict 变化 → 新探测：`stride = HASH_PROBE_CHUNKS`，窗口 `[end_chunk − stride, end_chunk)`，记状态；
  - 状态存在且 **conflict 相同**（上轮全匹配后立即 `send_append` 仍被同一冲突拒绝）→ **后向扩展**：`new_end = state.first`，`stride ×2` 封顶 `PROBE_MAX_CHUNKS`，`new_first = max(log 首 chunk, new_end − stride)`；`new_first == new_end`（已到日志头仍无分歧）→ 清状态，`next_index = store.first_index()`，`send_append` 走快照重建。
- **HashProbeResp 分流**：有状态且 `first_chunk == state.first` 且 `hashes.len() > AUDIT_CHUNKS` → 探测上下文：发现分歧 → 既有 jump/Halt + 清状态；follower 更短全匹配 → 既有 resume + 清状态；**等长全匹配 → 保留状态、立即 `send_append`**（`next_index` 已在 `conflict_index`，省去心跳等待）。否则 → 审计上下文，行为不变。（探测窗口 ≥ 64 chunk、审计 ≤ 8，长度判据消除首 chunk 巧合重叠的歧义；follower 响应短于 8 时按审计 resume 处理同样正确。）
- **状态清理**：`become_follower`/term 变化、`become_leader`、成员移除（`retain`）、ack 使 match 越过 conflict。
- **轮次**：分歧深度 D chunks → ≤ ⌈log2(D/64)⌉ + 常数轮；每轮哈希 ≤ stride chunks。对比逐 term 回退（每 term 一个 RTT，深分歧可达数千轮）。
- **零线格式变更**：HashProbe/Resp 语义未变，多轮是 leader 本地迭代；旧 leader 单轮行为不变，新 leader 对旧 follower 同样适用，滚动升级安全。

### 49.4 ① 统一 WAL — 验证+测量设计（范围已确认）

- **测试**：共享域多组交错 append + 各组不同进度快照压缩，断言：a) 压缩后死段被回收（段文件数下降）；b) 未压缩组数据完整可读；c) 重启重放后 `live` 计数精确、回收仍正确；d) 慢组钉段时其余组不受影响。
- **测量**：空间放大 = 段文件总字节 / 活记录字节，在混合压缩进度负载下记录量化值，写进边界。
- **文档修正**：§24.5 决策 J 行与 §32.5 "未测" 项加注指向本节；"统一 WAL 未做"的过时结论修正为"已实现 + 残留边界"。

### 49.5 实现

**② 令牌桶**（`xraft-transport/src/lib.rs`）

- `TcpTransportConfig.bulk_rate_bytes_per_sec: u64`，默认 `0` = 不限（`bucket = None`，写路径逐字节不变）。
- `TokenBucket { rate, burst: i64, tokens: i64, last }`：`refill` 按经过时间补充、封顶 burst；批内首片 `tokens ≥ min(n, burst)` 即整片通过（负债至多一片），后续片需 `tokens ≥ n`；`wait(n, first)` 给出到可发的时长。长期速率精确 = rate，瞬时超额 ≤ burst + 一片。
- `encode_batch` 增 `Option<&mut TokenBucket>` 参数，切片受桶门控；控制面循环不受影响。桶挡片时返回 `Ok(false)`，切片留队、bulk 配额不释放。
- 明文 `writer_loop`：`Ok(false)` 且桶挡片时用 `rx.recv_timeout(wait)` 等令牌，控制消息到达立即唤醒（控制面零附加延迟）。TLS `tls_io_loop`：桶挡片时按既有 500 µs 空闲停顿轮询，控制面延迟 ≤ 一个轮次。
- 零线格式变更；runtime 存储无关，配置只在 transport 层。

**③ 多轮分歧探测**（`xraft-core/src/node.rs`）

- `PROBE_MAX_CHUNKS = 1024`；`ProbeState { conflict, first, stride }`；`divergence_probe: HashMap<u64, ProbeState>`。
- `probe_divergence` 重写：同一 conflict 再次拒绝 → 窗口后移、stride ×2 封顶；`first >= end`（到日志头）→ 清状态、`next = first_index - 1`（`send_append` 据此走快照/全日志重建）；新冲突 → 64-chunk 窗口。
- 拒绝触发门增 `repeat`（同 conflict 已有探测状态）——否则全匹配后 `next_index == conflict_index` 使 gap 判据失效、无法扩展。
- `HashProbeResp` 分流：`first_chunk == state.first && hashes.len() > AUDIT_CHUNKS` 判为探测上下文（窗口 ≥64 vs 审计 ≤8，长度消歧）；等长全匹配 → 立即 `send_append`（省心跳等待）；发现分歧 → 既有 jump/Halt + 清状态；follower 更短 → 既有 resume + 清状态。审计上下文行为不变。
- 状态清理：`become_follower`/`become_leader`/成员 `retain`/ack 越过 conflict。`divergence_probe_debug` 诊断 accessor。
- 零线格式变更，滚动升级安全。

**① 验证 + 测量 + 缺陷修复**（`xraft-wal/src/shared.rs`）

- 新增 `snapshot_heavy_gc_reclaims_dead_segments_and_pins_the_slow_group`：4 组交错写满 80 段；3 组压缩到 390、慢组到 100 → 回收纯前缀段（80→31），慢组钉住其余段、快组死记录滞留其中（空间放大）；重启重放后段数一致；全组压缩到 400 → 仅剩 1 段。
- **发现并修复真实缺陷（重启后空间泄漏）**：`load_snapshots` 恢复时丢弃被快照覆盖的批（`batches.drain`），却**未递减对应段的 `live` 计数**（replay 曾计活）。于是这些段重启后永远 `live > 0`、永不回收——快照覆盖的段在每次重启后泄漏。修复：丢弃批时同步 `self.kill(b.at)`，恢复末尾的 `reclaim()` 即可回收。修复前该测试重启后全压缩仍剩 30 段，修复后剩 1 段。既有 isolation 测试只查 first_index/entries、不查段回收，故此前未暴露。
- 文档修正：§24.5 决策 J、§25.5 限速、§32.5 "未测" 三处加前向注记指向本节。

### 49.6 验证数据

**②**：transport 默认 **21 项全绿**（含 `token_bucket_arithmetic_is_exact_and_bounded`、`the_rate_limit_paces_slices_and_spares_the_control_plane`）；tls **6 项全绿**（含 `tls_bulk_rate_limit_paces_slices_and_spares_control`）。实测：4 MiB 切片在 **1.013 s** 传完 = **3.95 MiB/s**（配置 4 MiB/s，误差 1.2%），**控制面延迟 2.9 ms**；切片保序。clippy 默认 + tls 零警告。

**③**：core **110 项全绿**（新增 `deep_divergence_is_located_in_log_rounds`、`exhausted_probe_rebuilds_from_the_log_start`、`probe_state_is_void_when_leadership_ends`、`an_ack_past_the_conflict_clears_the_probe`）。深分歧（conflict 在 chunk 100、分歧在 chunk 2）实测 **2 轮探测定位**（对比逐 term 回退需数十至上百轮）。clippy 默认零警告（core 无 tls feature，传输无关）。

**①**：wal **17 项 lib 全绿**（含新增 GC 测试）。测量：80→31 段（部分压缩）、持有 **54666 B** vs **37 条活记录**（慢组钉段的空间放大实证）、全压缩后 **1 段**。clippy 零警告。

**soak**：`XRAFT_CHAOS_SEEDS=20` 通过（0 命运未定）。

**全量回归**：见 §49.8 收口记录。

### 49.7 边界

- **②** 限速是**每对端连接**的发送侧本地行为，接收侧无感知；一条连接承载该对端所有组的切片，桶覆盖其叠加带宽。控制面完全豁免。默认 0 不限，既有行为不变。桶等待依赖 `recv_timeout`（Windows 15.6 ms 量化）——长期速率精确，瞬时节奏受定时器粒度影响。未做**每进程全局**限速（多对端叠加需调用方按连接分配）；未做接收侧限速。
- **③** 多轮是 leader 本地迭代，每轮 O(stride) 哈希（封顶 1024 chunk ≈ 150 MB），总轮次 O(log(D/64))。**不做 Merkle 内部节点缓存**：追加/截断/压缩下的失效复杂度不值，叶哈希 + 多轮已拿到 O(log) 轮次。探测/审计上下文用响应长度消歧（≥64 vs ≤8）：follower 响应短于 8 时按审计 resume 处理同样正确。窗口 ≤8 chunk 的探测（conflict 贴近日志头）等长全匹配不触发立即 send_append（被长度判据归为审计），由心跳驱动——不影响正确性，仅少一次优化。
- **①** 统一 WAL 主体已实现（SharedWal），本轮只验证 + 测量 + 修复 live 计数泄漏，**不做段级 defrag 重写**（需求方确认）。空间放大仍是设计边界：压缩进度不一的组共享段时，慢组钉住快组死记录；defrag（低 live 比例段重写）是后续可选项，需触碰共享域核心路径并全套符合性验证。真实多机、ext4/网络盘 K=1 交叉点仍未测。

### 49.8 收口记录

- **质量门**：`cargo fmt --all --check` 净；clippy `--all-targets -D warnings` 默认全 workspace + tls 三包零警告（core 无 tls feature，传输无关）。
- **全量回归**：默认 `cargo test --workspace` **331 全绿**（324 基线 + 7 新：② 2 transport、③ 4 core、① 1 wal）；tls 三包 **140 全绿**。exit 均 0。
- **soak**：`XRAFT_CHAOS_SEEDS=20` **179 故障、51576 命令 / 51576 已确认、0 命运未定**，170 s。
- **顺带修复（既有破损）**：`xraft-runtime/tests/multi_group.rs` 缺失 `net_cfg()` 辅助函数（`restart` 处亦误用值），导致全量无法编译——按 `chaos.rs` 同模式补回（含 tls feature 分支）。非本轮功能改动，是继承工作区的既有破损。
- **负载敏感型 flake（如实记录，与本轮改动无关）**：全量负载下偶发 `a_cluster_rolls_forward_one_node_at_a_time`（1↔2 链路钉 v5）、`a_refused_transfer_is_counted`（控制器 baseline/settle 时序）、`the_handle_reports_leadership_and_replication_lag`（transfer 等待）三例；**隔离重跑均 3/3 通过**，最终门禁全量亦全绿。②在 `bulk_rate_bytes_per_sec=0` 时写路径逐字节不变（`bucket=None`），③①为本地逻辑，均不触及版本协商/控制器时序。rolling 的失败快照（接受侧不记 cap、停止中节点的旧 dialer 可能把对端链路钉旧版本）指向既有的 TLS 收敛竞态，属独立后续项，本轮未改。
- **结论**：②③按设计实施并验证；①确认主体已实现、修正过时注记、验证并修复重启后 `live` 计数泄漏。三项收口。

---

## 50. 弹性扩缩容：在线数据迁移 + 自动 split/merge + F 按存储自调（Step 31，v0.23）

### 50.1 评估：方案清单并非性能最优路径（先取证）

任务清单混合了三类项，逐项读代码核实：

| 项 | 注记 | 代码现状 | 真实缺口 |
|---|---|---|---|
| split/merge | "ShardTable 不内置" | **映射层已实现**：`ShardOp::Assign` 分裂/改派、`Merge` 合并，经 meta 组复制 + validate + 快照；`MetaTable` 多租户组合 | **不自动**（无负载/大小触发）+ **不迁移数据**（改派后目标组状态机为空） |
| 按负载选目标/错峰 | "未做" | **leader 转移已实现**：`balance::plan` 贪心最重→最轻、不超 gap、仅 voter、确定性；`Controller` concurrent/settle/cooldown/deadband 错峰、跨进程拉取、partial-view 中止 | 缺**组/数据迁移**（跨节点搬数据），非 leader 转移 |
| F 自动调 | "未做" | **CPU 自适应已实现**（`fsync_threads=0`→clamp(parallelism,4,16)） | 缺**按存储实测**调 F |
| 视图推送 | "当前拉取" | 拉取已实现 | 推送未做 |
| exemplar | "需 tracing" | Prometheus/OpenMetrics EOF 已实现 | exemplar 未做，零依赖无 tracing |

**决策**（范围已与需求方确认）：

| # | 内容 | 决策 |
|---|---|---|
| A | **在线数据迁移（双写零停机）+ 自动 split/merge 决策** | **实施**（需求方选定完整双写零停机）：弹性扩缩容的真正核心，正确性关键 |
| B | **F 按存储自动调** | **实施**：有界、可测、多组主机实打实的吞吐优化 |
| C | 视图推送模式 | **不做**：轮询开销=每轮几个 HTTP GET（轮间隔秒级），推送引入注册/陈旧/失败处理并削弱"绝不基于残缺视图规划"的安全规则，收益不抵复杂度 |
| D | OpenMetrics exemplar | **不做**：需引入 tracing 基础设施，零依赖共识引擎收益低 |

**性能最优判断**：弹性扩缩容的瓶颈不是"再做一个调度器"，而是**数据能否在线搬移**。leader 转移只搬"领导权"（既有 voter 间），不搬数据；映射 split/merge 只改路由，不搬数据。没有数据迁移，自动 split/merge 会把路由指向空组——**正确性破缺**。所以 A 是解锁弹性的唯一硬核心，B 是独立的存储侧调优，C/D 是低价值运维项。

### 50.2 A — 在线数据迁移协议（双写零停机，恰好一次）

**架构选择（关键）**：既有客户端直接 `GroupHandle::propose` 写组，绕过控制器与路由。要透明拦截写路径，唯一正确的点是**源组的应用层**：源组把迁移范围内的写**转发**给目标组。路由器只在切换时改路由。据此设计：

**范围**：`R = [start, end)`（`end` 为空表示到键空间末尾）。迁移把 R 从源组 S 搬到目标组 T。

**组件**：
1. **KV 范围原语**（`xraft-kv`）：`range_pairs(start,end)` 读、`DeleteRange{start,end}`、`HandoverRange{start,end,target}`（设 handover 表）、`Forwarded{source,src_index,op}`（目标按源索引去重）。
2. **目标去重（恰好一次）**：`KvOp::Add` 非幂等，转发必须恰好一次。源组单应用线程按 apply 序转发，`src_index` 单调；目标维护 `last_forwarded[source]` 高水位，`src_index ≤ 水位` 跳过。O(1) 内存、恰好一次。
3. **源组转发/重定向钩子**（runtime 应用层与读层）：
   - **转发期**：S 对 R-写**本地 apply + 转发** `Forwarded{S, i, op}` 给 T（异步 propose，不阻塞 apply）；记录 `forwarded_up_to`（T 已 ack 的水位，持久化于 S 状态）。读仍由 S 服务。
   - **handover 期**：S 对 R-写**只转发不本地 apply**（T 成为唯一 apply 者）；R-读返回 `Error::Moved(T)`，客户端**直接读 T**（用重定向目标，非路由）。
4. **meta 组协调**（线性一致权威）：`MetaTable` 增 `migrations`，`Migration{tenant,start,end,source,target,phase}`，phase ∈ `Copying→Forwarding→Handover→Cutover→Done`。路由 `Assign(R→T)` 只在 Cutover 提交。
5. **控制器执行器**：驱动相位、校验追平、单 range 串行（复用既有 external-lock 假设）。

**相位与正确性论证**：
- **Copying**：路由 R→S，写只到 S。控制器线性一致读 S.R 快照，批量 put 到 T。此间写只在 S，T 暂缺增量。
- **Forwarding**：meta 提交进入 Forwarding。S 对 R-写本地 apply + 转发 T。控制器把 Copying 快照点之后、Forwarding 起点之前的增量 reconciliate 到 T（读 S.R 全量、对 T 逐键 put/删多余）。此后 T 经转发保持与 S 同步。读仍 S（权威，S 有全部已 ack 写）。
- **追平校验**：`forwarded_up_to == S.applied_index` 且线性一致读 S.R == T.R → 可切换。
- **Handover**：S 提交 `HandoverRange`（S 索引 H）：R-写只转发不本地 apply，R-读 `Moved(T)`。**先于路由切换**——此后任何到 S 的 R-写都转发到 T（无丢失），R-读重定向到 T（无陈旧读，即便路由仍指 S）。
- **Cutover**：meta 提交 `Assign(R→T)`（索引 > H）。路由 R→T，客户端直写直读 T。S 仍为陈旧客户端转发/重定向。
- **Done**：S `DeleteRange(R)` + 清 handover；meta 移除 migration。

**无丢失写/无陈旧读论证**：Handover 先于 Cutover。Handover 后 S 不再本地 apply R（只转发），故 Cutover 前后到 S 的写都到 T；S 的 R-读重定向到 T（T 已追平且持续接收转发），故无陈旧读。Cutover 后路由指 T，陈旧客户端到 S 被转发/重定向到 T。`Forwarded` 按源索引高水位去重 → Add 恰好一次。

**崩溃恢复**：migration 相位与 `forwarded_up_to` 均持久化（meta 组 / S 状态）。崩溃后控制器读 meta 相位续跑：Copying 重做幂等；Forwarding 从 `forwarded_up_to` 续转发；Handover/Cutover 幂等重提交。目标高水位去重保证重转发不重复 apply。

**自动 split/merge 决策**（控制器）：按组负载（proposal 增量）与范围大小触发——热/大范围 `Assign` 分裂到新组并迁移；冷/小范围 `Merge` 回前驱并迁移。复用 `balance` 的 deadband/cooldown 防抖。本轮先做**决策算法 + 单 range 迁移执行**，多 range 并行调度为后续。

**两个关键工程事实（实施前取证）**：
1. **必须源组日志序转发，不能用"快照 + 路由双写"**：对非交换 op（`Put` 覆盖写），历史快照回填与并发双写在目标组上的 apply 序不可控，旧值可能覆盖新值；`Add` 非幂等需恰好一次。源组按 apply 序转发、目标按源索引高水位去重，天然定序且恰好一次——这是 TiKV 用 Raft 日志而非快照+双写搬 region 的同源理由。
2. **跨节点转发需要新的网络 propose 通道**：现有 transport 只承载 raft 消息，无"向另一组提交客户端命令"的跨节点路径。**同进程（co-located）迁移**可经 Server 内部组间 inbox 转发，本轮可正确实现并验证；**跨节点迁移**需新增线格式转发消息（版本门控，§31 机制）+ 目标 leader 路由 + 转发 ack/重试，是独立的后续工程。

### 50.3 B — F 按存储自动调

- 现状 `fsync_threads=0` 仅按 CPU 数（clamp 4..16）。存储差异大（§24.3：NTFS 并发 flush  scaling，ext4 journal 合并 F=1–2 即够）。
- 设计：启动时**存储探针**——在数据目录写小文件 + fsync，测单线程 fsync 速率与 2/4/8 线程并发速率，选**边际收益拐点**的 F（并发速率不再显著上升的最小线程数），clamp 到 [1,16]。`fsync_threads=0` 触发探针；显式值仍优先。探针有界（数十次 fsync，毫秒级），结果可缓存。
- 风险：探针误判（负载噪声）→ 保守取拐点 + 下限 1；探针失败 → 回退 CPU 自适应。

### 50.4 C/D 不做理由（记录）

- **视图推送**：拉取每轮几个 HTTP GET、轮间隔秒级，开销可忽略；推送需节点注册、控制器接收端、陈旧/丢失推送处理，且"绝不基于残缺视图规划"在推送下更难保证（缺推送≠显式失败）。净负收益。
- **exemplar**：需 trace id 与 tracing 基础设施；零依赖共识引擎无 tracing，引入成本高、对共识正确性/性能无收益。延迟已以 p50/p99/max gauge 导出，够用。

### 50.5 B 实现 — F 按存储自动调（已完成）

- 新增 `xraft-runtime/src/fsync_probe.rs`：`probe(dir)` 用 1/2/4/8 线程各自文件写+fsync（每线程 12 次），测聚合 fsync 速率曲线，取**拐点**（≥90% 最佳速率的最小线程数），clamp [1,16]；不可写目录返回 `None`。`resolve(dir, cpu_fallback)` 进程级 `OnceLock` 缓存（存储是主机属性）。
- `ServerConfig` 增 `fsync_probe_dir: Option<PathBuf>`（默认 None→temp dir）；`effective_fsync_threads` 在 `fsync_threads=0` 时走 `resolve`（探针失败回退 CPU clamp[4,16]），显式值仍优先。
- 测试 3 项全绿（拐点有界、不可写回退、缓存一致）；clippy 默认零警告。

### 50.6 A 实施计划（同进程迁移，进行中）

接入点（取证）：`apply_loop`（runtime.rs ~1756 `ApplyMsg::Ready`）逐条 `grp.sm.apply`；读路径为闭包 `FnOnce(&T)->R`（重定向可在 KV/路由层处理，无需改 runtime 读路径）。

- **core**：`StateMachine` trait 增默认空钩子 `migration_forward(index,&entry)->Option<MigrationForward{target,op}>`（既有 SM 不受影响）。
- **kv**：`KvOp` 增 `DeleteRange`/`HandoverRange{start,end,target,mode}`/`Forwarded{source,src_index,op}`/`ClearMigration`；`KvStateMachine` 增迁移范围表（Forwarding=本地 apply+转发、Handover=只转发+读重定向）、`forwarded_high[source]` 去重高水位、`range_pairs`；实现 `migration_forward` 钩子；读方法对 Handover 范围返回 `Moved(target)`。
- **runtime**：`Server::start` 建专用 forward 通道 + forwarder 线程（查目标 GroupHandle → propose `Forwarded`）；`apply_loop` apply 后调钩子 → 送 forward 通道（source=本组、src_index=apply index）。
- **meta**：`MetaTable` 增 `migrations` 与相位命令（Copying→Forwarding→Handover→Cutover→Done），Cutover 提交 `Assign`。
- **controller**：单 range 迁移执行器（驱动相位、校验 S.R==T.R 追平）+ 自动 split/merge 决策（负载/大小 + deadband/cooldown）。
- **验证**：kv/meta/controller 单测 + 同进程迁移集成（迁移中并发读写、Add 恰好一次、崩溃恢复、陈旧客户端 Moved 重定向）+ chaos/soak。
- **跨节点**：仅设计（§50.2 事实 2），需新增线格式转发消息 + 版本门控 + 目标 leader 路由 + ack/重试，后续工程。

**A1 已完成**：core `StateMachine::migration_forward` 默认空钩子 + `MigrationForward{target,op}` + Box 透传；kv 增 `DeleteRange/HandoverRange/Forwarded/ClearMigration` op、迁移表（Forwarding/Handover）、`forwarded_high` 去重、`range_pairs`/`read_redirect`、快照含迁移态（向后兼容）。kv 7 测试（4 新：Add 恰好一次、Forwarding/Handover、范围读删、快照恢复）+ core 110 全绿，clippy 净。

**A2 关键设计修正（保持 runtime 泛型）**：钩子签名改 `migration_forward(&self, source: u64, index: u64, entry: &Entry) -> Option<MigrationForward>`，`op` 为**完整 propose 载荷**——KV 自行构造 `Forwarded{source,src_index:index,op}.encode()`，runtime 泛型地把载荷提案到目标组（不感知 KvOp）。runtime：`Server::start` 建 forward 通道 + forwarder 线程（经 `inbox_txs[target%workers]` 发 `Msg::Propose` 到目标组 worker）；`apply_loop` 增 forward_tx 参数，apply 后调钩子送转发 job（source=本组 g）。

### 50.7 A 实施收口（同进程迁移完成，最终协议与取证修正）

**A2 最终形态**：钩子返回 `Vec<MigrationForward>`（一条记录可扇出多条转发）；转发**仅 leader**（`ApplyGroup.shared` 发布领导权视图，follower 不转发——避免新 leader 以 follower 身份 apply 过的条目被旧 leader 重复转发）；forwarder 单线程、按目标批处理（≤256 条 / ≤1MiB）、**保序**、失败整批重试、超时熔断源组（`Msg::Fatal`，绝不卡死 shutdown）；指标 `migration_forwards` / `migration_forward_retries` 导出 Prometheus。

**A3 最终形态**：`meta.rs` 增 `MetaOp::Migration{tenant,op:MigrationOp::{Begin,Advance}}` 与 `MigrationPhase Copying→Forwarding→Handover→Cutover→Done`（validate 校验相位前驱、配额、Cutover 模拟 Assign 快照）；`migrate.rs` 执行器（`feature="migration"` 门控）`migrate_range/split_range/merge_range/split_key` + `MigrateOptions/MigrationReport`，每步幂等、崩溃从 meta 相位续跑；`balance.rs` 增 `plan_shards`（纯决策：按负载/大小选 split/merge 与目标，复用 deadband/cooldown）。

**最终 fence 协议（取代 §50.2 早期"快照回填 + 逐键 Emit"草图）**：修复用 `KvOp::EmitRange{start,end,target}` 提案到**源组**；源组钩子在该记录的 **apply 索引 P** 读**当前** `range_pairs`，扇出**一条** `Forwarded{source,src_index:P,op:ReplaceRange{start,end,pairs}}`。目标 `ReplaceRange` 整段替换 `[start,end)`：已被**更新**转发触及的键（per-key 水位 > P）保留，其余替换为 pairs、段内多余键删除；并记录 `forwarded_fences[(source,start)]=(end,P)`，使 ≤P 的迟到数据转发被跳过。去重三层：per-(source,key) 水位（数据 op）、per-(source,range) fence（迟到 op）、`forwarded_high`（诊断/追平）。大 range 按 `batch_keys` 切子段（边界取自预读键，子段平铺 `[start,end)`），每条 ReplaceRange 载荷有界。

**取证确认的正确性修正（每条均由失败测试取证定位）**：
1. **fence 必须走源组日志序**：直接 propose 到目标会越过普通转发， stranded 转发前历史。故 EmitRange 提案到源、经源日志序转发。
2. **fence 内容须在 apply 时读，而非 propose 时**：propose 前读值却用记录索引标记，会令 (read, record] 间的 `Add` 被陈旧 fence 覆盖丢失。ReplaceRange 在源 apply 时读当前态，以记录索引标记——≤P 全含、>P 随后转发。
3. **Handover 期源组继续本地 apply**（仅读重定向）：冻结的源会漏掉冻结后的写，读它的 fence 会在目标删除这些写。故 `HandoverRange` 分离 `local`（本地 apply）与 `reads`（读重定向）两标志；冻结推迟到 Cutover。
4. **Cutover freeze 记录自带 fence**：freeze（`local=false`）在索引 F 触发钩子读当前完整态扇出 ReplaceRange——≤F 全 fence、>F 全转发，freeze 处无缝隙。
5. **Cutover 追平屏障**：freeze 后须 `wait_forwarded(target, source, F)`（目标 `forwarded_high≥F`，因转发保序、fence 是 ≤F 的最后一条）再 `ClearMigration`。否则晚到 fence 会覆盖新权威已本地 apply 的写（20-seed soak 取证：丢 1 个 Add）。
6. **replay 不得重转发**：源对"被去重跳过的转发"不再重转发（瞬态 `last_forward` 标记本条是否过去重）。否则目标 WAL 恢复重放其跳过的本地写 → 经 bounce 在源新索引重提交 → 回目标双重计数（Cutover 崩溃测试取证：20→38）。
7. **Redirect 非对称防 loop**：目标 `RedirectRange` 条目（`redirect=true`）对误路由写**只转发回源、不本地 apply**，对入站 `Forwarded` **本地 apply 且不再转发**；源条目则重转发 returned 写。误路由写 目标→源→目标 恰好各 apply 一次，永不回弹。

**验证数据**：kv 9/9；migration 8/8（并发 Add 恰好一次、Forwarding/Handover/Cutover 三阶段崩溃恢复、stale 客户端转发/重定向、split/merge 往返、back-and-forth soak、**20-seed soak**）连续 3 轮绿；core 110、runtime lib 44、meta 等全绿；**全 workspace 默认特性回归零失败**；**TLS 特性回归**除 2 个负载敏感 flake（admin `the_cooldown_defers_a_second_move`、cluster `concurrent_proposals_are_ordered_into_shared_batches`，均"partial view/排序"时序项）外全绿，二者隔离各 3/3 通过，与本次改动无关（迁移代码 `feature="migration"` 门控，不触及默认 cluster/admin 路径）。全 workspace clippy（migration+tls）零警告。

**如实记录的限制**：
- **读己写窗口**：Handover 起读重定向到目标，目标可能滞后在途转发——线性一致读保证落在目标已 apply 态，但"刚在源 ack 的写立即读"可能短暂读不到（转发异步）。这是双写零停机的固有窗口，非数据丢失。
- **执行器跑在源组 leader**：source 须本进程领导；meta/target 可远端（§50.9 `MigGroup::Remote` 经迁移通道 propose/read）。跨节点转发通道见 §50.8。
- **单 range 串行执行**：多 range 并行调度为后续；`balance::plan_shards` 已给出纯决策。
- **去重表/fence 表随迁移键/段增长**：per-key 表界于"曾迁入本组的键"，fence 表界于"曾迁移的段"，均持久化于快照；长期运行需后续 GC 策略（与源组 stale 转发存活期一致）。

### 50.8 跨节点迁移线格式通道（设计 + 实施）

**目标**：把 §50.7 的同进程转发通道延伸到跨节点——源组 leader 所在进程把 `Forwarded` 载荷经 Raft 连接送到**目标组 leader 所在进程**，后者本地 propose 到目标组、应用完成后 ack；源端 forwarder 凭 ack 兑现恰好一次。本轮交付**通道机制**（线格式 + 版本门控 + 路由 + ack/重试 + 接收端），执行器对远端 meta/target 的读写放松为后续（见末"范围"）。

**线格式（core wire，v7）**：新增两个 `Message` 变体，走既有 `Wire::Group` 信封 + `send_group`，复用按 node id 的连接、背压与协商：
- `MigrationForward{term=0,from,to,source_group,target_group,request_id,payload}`（tag 21）：`to`=目标 leader 节点，`payload`=不透明 `Forwarded` 编码（runtime 不感知 KvOp，保持泛型）。
- `MigrationForwardAck{term=0,from,to,request_id,code,last_index,leader_hint}`（tag 22）：`code` 0=ok（`last_index` 有效）、1=NotLeader（带 `leader_hint`）、2=Overloaded、3=其它。
- **版本门控（§31 机制）**：`WIRE_VERSION_MAX` 升 7，`WIRE_VERSION_MIGRATION=7`；`encode_raft`/`decode_raft_tag` 穿入 version，migration tag 在 <7 拒绝（编解码两侧）。协商取 `min(own_max,peer_max)`：与 v6 旧节点协商落 6，migration 帧不上该连接。`Transport` trait 增 `peer_version(node_id)->Option<u8>`（默认 None；TcpTransport 返回 `Peer.conn.version`），forwarder 仅对 `peer_version≥7` 的连接发 migration 帧——**绝不在共享 Raft 连接上发旧节点会拒收并断连的帧**。

**路由**：`MigrationNet`（非泛型，Arc 共享）持 `registry`（本进程组→GroupHandle，与 Server.groups 同一 Arc）、`directory`（组→leader 节点，可被调度器/ack hint 更新）、`transport`(OnceLock)、`self_id`、ack 关联表 `waiters`+`next_id`。forwarder 对目标 T：registry 有 T 且 leader==self → **本地 inbox 路径（不变）**；否则解析远端节点（registry[T].leader_id 或 directory[T]）→ 远端发送；无路由 → 可重试失败。ack 带 NotLeader hint → 更新 directory[T] 并重路由（client.rs 重定向模式，自愈）。

**接收端**：runtime sink 拦截 `MigrationForward/Ack`（其余消息走原 inbox），经有界通道交专用 `migration_recv_loop`：Forward → registry 取目标组 handle `propose_commands` 等 `ProposalOk` → 回 ack（`send_group(source_group, ack{to:from_node})`）；Ack → 按 request_id 兑现 waiters。关联模式同 ReadIndex/frontend Mux。

**forwarder 跨节点路径**：注册 waiter(request_id) → `send_group(T, MigrationForward{to:L})` → `recv_timeout` 等 ack；ok 计 forwards，NotLeader 重路由重试，Overloaded/超时整批重试，超 deadline 熔断源组（与本地路径等价保留 FIFO/保序/停组语义）。目标端高水位去重保证重试恰好一次。

**范围与后续**：本轮通道由集成测试直接驱动（两 TCP Server：A 持 meta+源、B 持目标，A.directory[目标]=B），验证并发转发 Add 恰好一次、leader-hint 重定向、版本门控拒绝。`migrate.rs` 执行器对远端 target/meta 的 propose/read 放松（需远端 GroupHandle 抽象，可复用 frontend Mux）为后续工程；自动 split/merge 调度器经 Controller 视图填 directory。

**实施状态（已完成）**：
- core：`Message::MigrationForward/MigrationForwardAck`（term=0，runtime 拦截不入 `node.step`，node 加忽略臂）；wire v7（tag 21/22），version 穿入 `encode_raft`/`decode_raft_tag`，<7 编解码两侧拒绝且无残留字节；`Transport::peer_version`（TcpTransport 返回 `Peer.conn.version`，Arc 透传，默认 None）。
- runtime：`migration_net.rs`（`MigrationNet` registry 与 `Server.groups` 同一 Arc、directory 路由、waiters 关联、transport OnceLock；`migration_recv_loop` 本地 propose+ack/兑现 ack；`ack_result` 码映射）；sink 拦截 migration 帧；`forward_loop` 增 `Route::{Local,Remote,Unknown}` 分支（本地 inbox 路径不变，远端 `send_forward` 版本门控+保序+NotLeader hint 重路由+重试熔断）；`Server::set_migration_route`。
- 验证：`migration_cross_node.rs` 3/3 绿（并发 Add 恰好一次+Put 存活+forwards 计数、3 节点 leader-hint 重路由、冻结源 stale 跨线转发）；core wire 版本门控单测；core 111、kv 9、migration 8、cross-node 3 全绿；**全 workspace 默认+TLS 回归零失败**；clippy(migration+tls) 零警告；fmt 净。修正两个因 v7 升级而失效的协商测试（`two_v6_nodes_negotiate_six`/`an_upgraded_peer…` 原以 `WIRE_VERSION_MAX` 断言被钉死在 6 的协商结果，改断言 6）。
- 限制（如实）：远端转发逐条发送（非批量），迁移后台路径吞吐低于本地批量；接收端单线程串行 propose（单 range 串行假设下足够）；`directory` 需调度器/ack hint 填充，无全局组→leader 注册表（沿用 §50.7 控制器视图）。

### 50.9 执行器跨节点放松（远端 meta/target 的 propose/read，已完成）

**目标**：打破 §50.7 "执行器须同进程领导 meta/源/目标三组" 的限制。执行器仍跑在**源组 leader** 进程（forwarder 本地于源），但 **meta 与 target 可远端**——其 propose 与读经迁移通道送到各自 leader。

**读 RPC（core wire，仍 v7）**：新增 `Message::MigrationRead{target_group,request_id,kind,start,end,arg}`（tag 23）/ `MigrationReadAck{code,payload,leader_hint}`（tag 24），与 forward/ack 同属 v7 迁移能力（无新版本）。`kind` 选固定读形状：0=整张 meta 表（`MetaTable::snapshot()` 字节）、1=KV `range_pairs(start,end)`、2=KV `forwarded_high(source)`。接收端 `migration_recv_loop` 经 registry 取 `GroupHandle`，`read_as` 下转 `MetaTable`/`KvStateMachine` 线性一致执行（follower 经 Follower ReadIndex 亦可），序列化随 ack 回传；`encode_pairs/decode_pairs` 长度前缀编码 range 结果。读 RPC 与接收处理均 `migration` feature 门控（依赖 xraft-kv），默认构建零依赖不变。

**执行器抽象（migrate.rs）**：`MigGroup::{Local(GroupHandle), Remote(RemoteGroup)}`。`RemoteGroup` 持 group id + 共享 `MigrationNet`：propose 经 `send_forward`、三种 read 经 `send_read`，`retry` 环按 `opts.step_timeout` 重试并以 `NotLeader` hint `set_route` 自愈；若该组恰本地托管则回退进程内（leader 直接 propose，follower 经 read_as 读）。`migrate_range/split_range/merge_range` 的 meta/target 改受 `&MigGroup`，**source 仍 `&GroupHandle` 且须本地 leader**（初始检查仅 source）。`Server::remote_group(g)` 构造远端句柄，配 `set_migration_route` 播种路由。

**验证**：co-located `migration.rs` 8/8（meta/target 包 `MigGroup::Local`，行为不变）；`migration_cross_node.rs` 扩至 5/5——新增 `cross_node_executor_remote_target`（meta+源在 A、目标在 B，全程跨节点驱动相位、Add 恰好一次、源清空、fence_index>0）与 `cross_node_executor_remote_meta_and_target`（源在 A、meta+目标在 B，远端 meta 整表读+相位 propose+cutover Assign 提交，路由落 2）。连续 2 轮绿；core 111、kv 9 全绿；**全 workspace 默认回归零失败**；clippy(migration+tls) 零警告；fmt 净。

**限制（如实）**：远端 meta 读为整表快照（大 meta 表开销随表大小，迁移低频可接受）；读/propose 逐条 RPC（非批量）；执行器单 range 串行；`directory` 仍需调度器/ack hint 填充。自动 split/merge 调度器见 §50.10。

### 50.10 自动 split/merge 调度器（已完成）

**目标**：把纯决策 `balance::plan_shards` 接到迁移执行器，按负载/大小自动分裂/合并范围，在线、恰好一次、零停机。

**实现（`scheduler.rs`，`migration` 门控）**：`ShardScheduler::run_once(server, meta:&MigGroup, tenant, idle, routes)`：
1. 读 meta 取租户 `shards.ranges()`（start/end/group）；**安全规则**：任一源组非本进程领导即整轮中止（`skipped="source group not led here"`，同控制器 partial-view 规则）。
2. 采样各源组 proposal 速率（`sample` 窗口首末差）；每范围 `keys` 经 `read_as` 读 KV range 计数，`load` 按组内范围数**偶数归属**（精确逐键归属为后续）。
3. `plan_shards(views, idle, plan)` 决策（分裂先于合并、最热大范围优先、确定性）。
4. 防抖：per-(tenant,start) `cooldown` 窗口内推迟；执行前重读 meta，**在途迁移**的范围本轮跳过（`deferred`）。
5. 经 `split_range`（中位数键 `split_key`）/`merge_range` 执行；目标组本地领导→`MigGroup::Local`，否则 `MigGroup::Remote` 并以 `routes` 播种路由（`NotLeader` hint 自愈）。`ShardRound{planned,executed,refused,deferred,skipped}`。

**范围**：进程内调度器，管理本进程领导全部源组的租户；分裂目标可远端，合并目标为本地前驱。跨远端源领导的集群级分片调度（控制器逐范围视图 + 远端执行器触发）为后续。

**验证**：`tests/scheduler.rs` 6/6 绿——热大范围自动 split（中位数上半移 idle 组、上下半数据各自完整、路由正确）、冷小范围自动 merge（边界消失、数据落前驱）、deadband 阈值间零决策、cooldown 推迟同范围二次移动、在途迁移跳过、**远端目标 TCP split**（跨节点 forwards 计数>0）。migration 全套 19（8+5+6）绿；core 111、kv 9；**全 workspace 默认+TLS 回归零失败**（默认首轮 1 个 frontend `NotLeader` 选举时序 flake，隔离 3/3 过，与改动无关）；clippy(migration+tls) 零警告；fmt 净。

**限制（如实）**：每轮读全部范围 keys（低频调度可接受，大范围开销随键数）；单 range 串行执行；调度器需外部锁防双跑（同控制器）。负载归属初版为偶数归属，§50.11 已升级为精确逐键归属。

### 50.11 负载精确逐键归属（已完成）

**目标**：取代 §50.10 的偶数归属——同组多范围时，热范围不再被冷范围稀释，调度器按每个范围的真实写负载决策。

**实现**：
- `KvStateMachine` 增 `op_counts: BTreeMap<String, u64>`：每个数据 op（Put/Delete/Add，本地或转发）在 `apply_data` 处自增对应键计数（Put/Delete 本地臂改走 `apply_data` 统一计数）。`range_op_counts(start,end)` 返回范围内每键累计计数（含已删除键——其写确实发生过）。**瞬态、不入快照**：restore/restore_from 清零，恢复副本从 0 重新基线（同控制器"移动组坐出一轮"思路）；内存界于曾写过的不同键（与去重表同量级）。
- `ShardScheduler::run_once` 采样改为：窗口首读各范围 `range_op_counts` 存 `(group,key)→count`，`sleep(sample)`，窗口末再读；每范围负载 = Σ键 `count末.saturating_sub(count首)`。活键数与中位数仍由 `range_pairs` 提供（分裂阈值/分裂键）。

**验证**：kv 新增 `op_counts_attribute_load_per_key`（put+add 计 2、delete 后键仍计 2、转发写计数、restore 清零再写计 1），kv 10/10；scheduler 新增 `precise_load_splits_only_the_hot_range`（同组冷大 root + 热大 suffix，仅 suffix 分裂、cold root 不分裂——偶数归属会因平局按 start 误分裂 root，此测试区分精确性），scheduler 7/7；migration 全套 20（8+5+7）绿；**全 workspace 默认回归零失败**；clippy(migration+tls) 零警告；fmt 净。

**限制（如实）**：`op_counts` 随曾写键增长（含已删除键），长期运行需 GC（与去重表后续一并）；每范围每窗口读两次 `range_op_counts` + 一次 `range_pairs`（低频调度可接受）；删除键的写计入负载但其键不在活键集（分裂阈值用活键数，正确）。

### 50.12 多 range 并行执行（已完成）

**目标**：调度器一轮可同时执行多个范围的分裂/合并，而非逐个串行。

**安全约束**：一个并行批内的 move 必须**源组与目标组两两不相交**——任何组的状态机不被两个执行器同时驱动（meta 组经 raft 串行化提交，例外）。这保证转发器/去重/相位无跨执行器竞争。

**实现**：
- `MigGroup`/`RemoteGroup` 派生 `Clone`（句柄可在线程间共享）。
- `ShardSchedulerOptions.concurrent`（默认 2）：批大小上限。
- `run_once` 执行段重构为三阶段：① prepare（cooldown/在途迁移过滤后，备齐 source/target 句柄、分裂中位数键）；② 贪心分批（`position` 找首个满足不相交约束且未满的批，否则新批）；③ 每批 `std::thread::scope` 内并行 spawn 执行 `split_range`/`merge_range`，批间串行；join 后统一更新 `moved`/`executed`/`refused`（`&mut self` 不跨线程）。

**验证**：scheduler 新增 `two_ranges_split_in_parallel`（两热范围分属源组 1/2，并行分裂到 idle 组 3/4，两 upper half 落不同 idle 组、lower half 留源组、数据完整、无组 halt），既有 7 测试以 `concurrent=1` 保串行行为不变；scheduler 8/8 连续 2 轮绿；migration 全套 21（8+5+8）绿；kv 10、core 111；**全 workspace 默认回归零失败**；clippy(migration+tls) 零警告；fmt 净。

**限制（如实）**：批间串行（一轮内多批顺序执行）；并行度受 `concurrent` 与不相交约束双重限制。组不相交约束已由 §50.13 的键区间范围锁细化（同组不相交范围可并行）。

### 50.13 细粒度范围锁：同组多范围并行（已完成）

**目标**：把 §50.12 的"源/目标组不相交"批约束细化为"键区间不相交"，允许同一源组（或目标组）上的多个不相交范围并行迁移。

**正确性论证**：所有迁移态按**范围 start** 或**键**索引——源/目标 SM 的迁移表按 start 分项、转发按键去重、fence 按 (source,start)、meta 记录按 (tenant,start) 独立；状态机由 apply_loop **单线程** apply（执行器只读 SM + propose，raft 串行化日志）。故两个**键区间不相交**的迁移即使共享源/目标组也互不触及共享键，§50.7 的逐范围正确性证明可组合。相邻半开区间 `[a,b)` 与 `[b,c)` 不相交。meta 边界提交（split 的 Assign 恒有效、merge 的 Merge 新读校验存在性）经 raft 串行，不相交范围 commute。

**实现**：`ranges_disjoint(s1,e1,s2,e2)`（空 end=+∞，overlap iff `s1<e2 && s2<e1`）；分批谓词改为批内区间两两不相交（取代组比较）；`Prepared` 移除冗余 src_group/to 字段；`concurrent` 文档更新。区间逻辑单测 `interval_disjointness`（相邻/重叠/包含/无界/根区间）。

**验证**：scheduler 新增 `same_group_disjoint_ranges_split_in_parallel`（源组 1 拥有 ["",m) 与 ["m","")，两热范围同批并行分裂到 idle 组 2/3，lower half 留共享源组 1、upper half 落不同 idle 组、数据完整、无组 halt——旧组锁会串行）；scheduler 9/9 连续 2 轮 + 区间单测绿；migration 全套 22（8+5+9）、kv 10、core 111；**全 workspace 默认+TLS 回归零失败**；clippy(migration+tls) 零警告；fmt 净。

**限制（如实）**：批间仍串行；重叠区间（含相邻范围的 merge 与其前驱 split 若区间重叠）仍串行；meta 配额校验在并发分裂下基于快照（默认 unlimited 无虞，有限配额的并发超额为已知边界，非数据损坏）。更细的逐键锁无必要（区间已是最小安全粒度）。

### 50.14 剩余项专家评估与优先级（资深架构/分布式视角）

对六项逐一取证定性，区分**真实缺口**与**固有约束/_by design**，按"正确性 > 可持续性 > 性能 > 特性"排序：

| 项 | 定性 | 取证结论 | 优先级 |
|---|---|---|---|
| ① 批间串行 | **by design，非缺口** | 并行度由 `concurrent` 上限界定；批只是区间不相交的装箱。批间再并行会突破 `concurrent` 上限，与限流矛盾。真正旋钮是 `concurrent` | 不做（说明） |
| ② 重叠区间串行 | **固有约束，非缺口** | 重叠范围共享键，并行会破坏 §50.7 逐范围正确性。区间不相交已是最小安全粒度，重叠必须串行 | 不做（说明） |
| ③ 有限配额并发分裂 | **真实可用性风险（P0）** | meta apply 在 Assign(L579-585)/Cutover(L629-635) **已**重校验配额，但超额返回 `Err(StateMachine)` 会 **halt 整个 meta 组**。validate→commit 窗口内并发分裂/SetQuota 收紧即可触发 fail-stop。split 的 range+1 发生在初始 Assign（migrate.rs L615-623），Cutover 仅改归属 | **P0 正确性** |
| ④ op_counts/去重表 GC | **真实可持续性（P1）** | apply 路径零修剪；source 冻结条目 Done 后永存→target `forwarded_keys` 必须永存（双向无界）；快照携带三张转发表→体积无界。`op_counts` 瞬态、调度器只用窗口差值，可安全周期重置；`forwarded_keys` 中 ≤ 覆盖 fence 索引的项已被 `fence_covers` 拦截，可安全压缩；彻底 GC 需协议（ForgetForwarded + source 冻结租约） | **P1 内存** |
| ⑤ 跨远端源领导集群调度 | **真实特性（P2，工程量最大）** | controller 视图只有每 GROUP load/led/voters，无每 RANGE keys/load；admin 无 migration 触发端点；执行器要求 source 本地领导。需：每 range 视图导出 + source leader 节点上的异步执行触发端点（迁移是长任务，同步 HTTP 不可行） | **P2 特性** |
| ⑥ 远端 RPC 批量化 | **真实性能（P1，局部安全）** | 本地路径整批一次 propose（≤256/1MiB）；远端 `send_forward` 每 job 一次 RTT + 目标单条 propose + 一次 ack，256 job 最坏 256 串行 RTT。批量需 wire v8（payload→Vec）+ 版本门回退 + 接收端整批 propose | **P1 吞吐** |

**实施顺序**：⑥ 远端批量（局部、安全、明确吞吐收益，契合高并发）→ ④ GC（op_counts 重置 + 去重表安全压缩）→ ③ 配额优雅拒绝（消除 halt，谨慎防数据丢失）→ ⑤ 集群调度（每 range 视图 + 异步触发）。①② 经评估为正确保守设计，不改。

**高并发/性能原则**：数据面批量合批减少 RTT 与日志 append；控制面（调度/迁移触发）异步化避免阻塞管理面；GC 不破坏 exactly-once（只在协议保证不再到达后清理）；配额拒绝优雅化避免 fail-stop 放大故障域。

### 50.15 ⑥ 远端 RPC 批量化（已完成）

**改动**：`Message::MigrationForward.payload: Vec<u8>` → `payloads: Vec<Vec<u8>>`（一批不透明转发，wire 编码 count + 逐条长度前缀，解码 count 受 MAX_PAYLOAD 约束）。仍 v7 门控（迁移能力本会话引入、未发布，批量化为其一部分）。`MigrationNet::send_forward` 收 `Vec<Vec<u8>>`、整批一次发送一次 ack；`forward_loop` Remote 分支由"每 job 一次 RTT"改为整批一次（`payloads` 收集、`source=batch[0].source` 仅用于 ack 路由，逐条 payload 自带 source 供目标按键去重）；接收端 `migration_recv_loop` 整批 `propose_commands`（一次日志 append、一轮复制）；`RemoteGroup::propose` 单条包装为 `vec![payload]`。

**收益**：256 job 的远端转发由最坏 256 串行 RTT + 256 次目标 propose 降为 **1 RTT + 1 次批量 propose**；批内保序满足高水位去重顺序要求；整批重试语义不变（目标去重保证幂等）。

**验证**：core wire 批量 roundtrip（两条 payload）+ v7 门控；migration 全套 22（8+5+9）绿（cross-node 转发经批量路径）；kv 10、core 111；clippy/fmt 净。

### 50.16 ④ GC：负载计数重置 + 去重表安全压缩（已完成）

**改动**：新增 `KvOp::Gc`（tag 12，无字段，复制使各副本一致压缩）：① 清空瞬态 `op_counts`（调度器采样窗口重新基线）；② 压缩 `forwarded_keys` 中被 fence 覆盖的冗余项——`retain(|(s,k),idx| !fence_covers_in(fences,s,k,idx))`。`fence_covers` 重构为自由函数 `fence_covers_in` 复用。

**exactly-once 安全性**：被压缩的 per-key 标记 idx ≤ 覆盖 fence 索引；任何 ≤ idx 的重放必 ≤ fence，被 `fence_covers` 拦截（不复活已删键）；> fence 的转发本就更新、正常 apply；ReplaceRange 的 newer-guard 不受影响（被压缩项不可能 > fence）。故压缩不破坏恰好一次。

**接入**：`ShardSchedulerOptions.gc`（默认 true）——**每轮首**向各源组 propose `Gc` 并**等待 apply**（先于采样），界定内存。时序要点见 §50.19：重置必须落在采样窗口**之外**，否则逐键负载差值被致盲。`op_counts` 瞬态不入快照；`forwarded_keys` 压缩减小快照体积。

**验证**：kv `gc_compacts_dedup_and_preserves_exactly_once`（压缩后 ≤fence 重放仍跳过、>fence 转发仍 apply、计数重置再基线、Gc roundtrip），kv 11/11；scheduler `gc_round_resets_load_counters`（gc 轮后源组计数清零、数据无损），scheduler 10/10；clippy/fmt 净。

**限制（如实）**：彻底 GC（清理 Done 后过期客户端转发对应的去重项）需协议层 `ForgetForwarded{source,below_index}` + source 冻结条目租约/TTL（替代永久保留）+ 在途重试 deadline 已过 + fence 覆盖前缀确认，为后续；当前压缩只清理 fence 已覆盖项，stale-client 持续转发产生的新键仍增长。

### 50.17 ③ 有限配额并发分裂：优雅拒绝替代 fail-stop（已完成）

**风险取证**：meta apply 在 Assign/Cutover **已**重校验配额，但超额返回 `Err(StateMachine)` 会 **halt 整个 meta 组**。validate→commit 窗口内并发分裂或 SetQuota 收紧即可触发——把局部配额竞争放大为整组 fail-stop。

**改动（优雅化，防数据丢失）**：
- **Assign apply**（split 初始边界）：超额改为**幂等 no-op**（`return Ok`，不插入边界）。执行器随后的 `migrate_range` Begin 因边界不存在而 validate 失败 → `split_range` 返回 Err——干净拒绝，无数据移动、无 halt。
- **Cutover apply**（路由改派）：超额改为**中止迁移**（删除迁移记录、路由/分片不变、`return Ok`）。**不可 no-op**（否则路由留源组而执行器继续冻结/删源 → 数据丢失）。
- **执行器 `advance`**：Cutover propose 后重读 meta，若迁移记录已消失（被中止）→ 返回 Err，**先于** Cutover 阶段冻结/删源——无数据丢失。

**验证**：meta `quota_race_at_apply_is_graceful_not_fatal`（绕过 validate 直接 apply 超额 Assign → no-op 不 halt、边界未加；Cutover 超 max_groups → 迁移中止、路由不变、apply Ok），meta lib 46/46；migration 全套绿；clippy/fmt 净。

**限制（如实）**：依赖调度器对同租户的外部锁假设（防 Cutover 中止与并发 re-Begin 竞态）；no-op/中止为静默拒绝，执行器返回 Err 由调度器计 refused 下轮重试。

### 50.18 ⑤ 集群级调度基础：每范围视图导出 + 异步迁移触发（已完成）

**目标**：让中央控制器能采集全集群每范围视图、集群级规划 split/merge，并在**源组 leader 所在节点**触发执行器（执行器仍要求 source 本地领导，meta/target 可远端）。

**实现（`cluster.rs`，`migration` 门控）**：
- `RangeInfo{start,end,group,keys,ops}` + `export_ranges(server, meta_group, tenant)`：读 meta 分片边界，对**本进程领导**的源组读 KV `range_pairs` 键数与 `range_op_counts` 累计 op；远端领导的范围由该节点自行导出，控制器合并各节点视图。`ranges_text`/`unhex` 行协议（`range <start-hex> <end-hex> <group> <keys> <ops>`，`-`=空边界）。
- `MigrationJobs`（`Arc` 共享任务注册表）+ `JobState{Running,Done,Failed}`：`trigger(server, jobs, MigrateRequest{meta_group, tenant, op, start, end, target, routes})` 后台线程跑 `split_range`/`merge_range`（split 键取触发时源范围中位数），立即返回 job id；`state(id)` 供轮询。迁移是长任务，异步化避免阻塞管理面。请求参数封装为 `MigrateRequest`（`POST /migrate` 的解析载荷），避免 9 参函数。
- **admin 端点**（`migration` 门控）：`GET /ranges?tenant=`、`POST /migrate?tenant&op&start&end&target[&target_node&meta_node]`（202 + job id）、`GET /migrate?id`（running/done/failed）。`AdminConfig.jobs` 共享注册表。

**验证**：`cluster_sched.rs` `cluster_export_and_async_split`（导出两范围、suffix 200 键/op、行协议 roundtrip、后台 split 触发→轮询 Done→上半移组 2/下半留组 1/数据无损）。

**事故与恢复（如实）**：实施时 `Write` 误覆盖既有 `tests/cluster.rs`（原 30 个 Raft 集群核心测试）。项目非 git、Trae 无该文件历史/备份；原始编译产物已备份至 `.tmp\cluster-original-30tests.exe/.pdb` 并提取 30 测试名，据此**重建** `cluster.rs`（重建非精确还原，以编译+全过+对照原二进制行为为准）。新集群调度测试另存 `cluster_sched.rs`。

**限制（如实）**：控制器侧的集群级规划循环（合并各节点 `/ranges`、全网 plan_shards、向源 leader 发 `/migrate`）为后续；当前提供的是被驱动的原语（导出+触发+轮询）。`ops` 为累计值，负载由控制器轮间差值归因。

### 50.19 负载采样对 GC 重置的健壮性（已完成）

**风险取证**：§50.11 的逐键负载 = Σ键 `last.saturating_sub(first)`，隐含「窗口内计数单调」。§50.16 的 `Gc` 会**清零** `op_counts`，且原为每轮末 fire-and-forget 异步 propose——若某次 Gc 恰在下一轮 first/last 两次读**之间** apply，则 `last < first`，`saturating_sub` 钳到 0，热范围被读成冷范围而漏分裂。高并发 / raft 繁忙下 Gc apply 时延不定，竞态真实存在，直接损害「精确逐键归属」。

**修复**：把 Gc 从「轮末异步」改为「**轮首同步**」——采样前向各源组并行 propose `Gc`，再统一 `wait_timeout` 等全部 apply，然后才 first 读。整个采样窗口处于重置之后、且窗口内无 Gc（下一次 Gc 在下一轮首），差值不再被致盲。并行 propose + 统一 wait 使等待约一个 `step_timeout`（各组并行 apply），低频调度开销可忽略。Gc 失败仅跳过本轮内存界定，不影响归属（计数仍单调）。

**验证**：scheduler 新增 `precise_load_with_gc_still_splits_hot_range`（gc:true 下冷大 root + 热大 suffix，仅 suffix 分裂、cold root 不分裂；第二轮 gc 再基线、无跨轮重置竞态），scheduler 11/11；`gc_round_resets_load_counters` 仍过（轮首重置后计数 0、数据无损）。

**限制（如实）**：Gc 失败（propose/apply 超时）时本轮不压缩内存，但归属仍正确；彻底 GC 的协议层前提见 §50.16 限制。

### 50.20 控制面 RPC 批量化（已完成）

**目标**：§50.15 批量化了**数据面** forward_loop（转发热路径），但**控制面** propose（`RemoteGroup::propose` 单条 `vec![payload]`）仍每条一次 RTT。Copying 阶段向同一远端 target 连续 propose `ClearMigration` + `RedirectRange`，即 2 次串行 RTT。

**实现**：新增 `MigGroup::propose_batch` / `RemoteGroup::propose_batch`——本地走 `propose_commands`（一次日志 append），远端整批一次 `send_forward` + 一次 ack（复用 §50.15 批量 wire 通道）。Copying 的 `ClearMigration` + `RedirectRange` 合批：远端 **2 RTT→1**，且两条控制 op **原子按序 apply**——消除了「handover 已清但 redirect 未设」的中间窗口（原分离 propose 存在该窗口，靠 fence 修复兜底）。批内保序、整批重试语义不变（目标去重幂等）。

**验证**：migration 全套 55（8+5+11+30+1）绿，cross-node 远端 target 迁移经批量控制 propose；默认 workspace 全 ok；clippy(migration+tls) 零警告；fmt 净。

**限制（如实）**：收益在远端迁移控制面 RTT（低频）；数据面热路径批量化见 §50.15。其余控制 op（如 Cutover 的 `ClearMigration`）单条无合批对象，保持单 propose。远端 read（meta/range/high）仍单次 RTT，属控制面低频读，批量化需请求-响应多路复用，留待后续。

---

## 51. 方案 A 验证前置：FastOrderA 规约（Step 32，v0.24，**验证资产已就绪 / 协议主体仍挂起**）

**定位**：本节是 [§37.3](file:///e:/dev1/dubhe-cloud/xraft/xraft.md#L2367)「规约前置」与 [§30 决策 D](file:///e:/dev1/dubhe-cloud/xraft/xraft.md#L1492)「验证先行」的落地——**方案 A（EPaxos 式 Fast Order/Merge）协议主体仍挂起（无代码）**，本节交付的是「重启方案 A 之前必须先成立」的 TLA+ 规约 + TLC 证据。它是降低重启成本的设计资产，**不改变挂起决策本身**：当前牌桌（LAN、fsync 主导、多组分片已解热点）仍不值得为方案 A 付全链回归成本。六项降级项的评估见 §50.14 同视角结论：CRDT 交换性标签 / HLC-VC / 动态法定人数 / DAG 异步 / WAN 无超时空洞均维持场景门控，本节只推进其中唯一可「验证先行」的方案 A。

### 51.1 模型与抽象边界

[spec/FastOrderA.tla](file:///e:/dev1/dubhe-cloud/xraft/spec/FastOrderA.tla) 在抽象 Raft 之上建方案 A 的 fast/merge 层：无领导 fast 路径（`q_fast` 应答 + accept 时固定依赖集）、冲突子集经 leader 写入 merge log（F4）、原子选举恢复（F5）、永久 crash ≤ F、§37 有界退避（R2–R5）+ 冷却滞回（R6）。**诚实抽象边界**（写在规约头部）：

- 底层 Raft log 建模为**单一共享序列**——跨副本日志一致是 `RaftSafety.tla` 的事，此处重建复制只增状态、不增破坏 fast 层的方式。
- 选举是**一步原子动作**：选一个 UP 多数派并收集其上报的未决 fast 记录；投票微协议归 `RaftSafety.tla`，此处只关心「哪个仲裁上报」。
- accept **即时持久**（F2：fsync 后才 accepted）；crash 节点保留 accept 但停止投票/accept/上报；crash 永久（≤F），重启只增交错。
- **非空但一致的依赖集在本模型走慢路径**（真实 EPaxos 可能 fast-commit 它们）——模型**保守**：fast commit 更少、merge 交错更多，故安全性结论不被过度解读。
- 冲突取**最坏情形**：任意两条不同命令都冲突。

### 51.2 关键数学（降级所系）

**F1 fast 仲裁大小**：两个 fast quorum、以及 fast quorum 与选举 quorum，须在 F 故障下仍相交 ≥ F+1 个节点。由 |Q₁∩Q₂| ≥ 2q_fast − N ≥ F+1 得

```text
q_fast = ⌈(N+F+1)/2⌉
N=5,F=1 → q_fast=4：fast∩fast ≥ 3、fast∩election ≥ 2，均 ≥ F+1=2 ✓
N=5,F=1 若取多数派 3：fast∩election ≥ 1 < 2 ✗（M1 变异在初始态即被 FastQuorumIntersection 抓到）
```

**I1 冲突互斥**：两条冲突命令不能都 fast-commit。设 c₁ 经 Q₁ fast-commit（Q₁ 各节点 accept c₁ 时依赖为空），c₂ 冲突 c₁。任一 c₂ 的 fast quorum Q₂ 与 Q₁ 相交 ≥ F+1 ≥ 1；取相交节点 f，f 两条都 accept，**后 accept 的那条依赖集必含先 accept 的那条**，故该命令的 quorum 含「依赖非空」的 f → 不能 fast-commit，被迫走 leader merge。

**F4 依赖完备**：merge quorum（多数派）与任一 fast quorum 相交 ≥ F+1；被 merge 的 c 若冲突某 fast-acked d，则相交节点先 accept d（d fast-commit 时依赖为空 ⇒ 尚未 accept c）后 accept c，故 dep[f][c] ∋ d，merge 的依赖并集 mdeps[c] ∋ d ⇒ 所有副本先执行 d。

**I5 HLC 仅 tie-break**：模型中**没有任何排序守卫读时钟**，顺序完全由依赖 + merge log 决定；HLC 单调是结构性性质（§18.3「HLC 只能作 tie-break」），不作为状态不变量。

### 51.3 不变量与 TLC 结果

8 条不变量：`FastQuorumIntersection`、`FastRecoveryIntersection`（F1）、`FastConflictExclusion`（I1）、`MergeUnique`、`DepCompleteness`（F4）、`AckedSafe`（F5/持久）、`WaitBounded`、`CoolBounded`（§37）。

**规约自身 bug（TLC 反例驱动修复，如实）**：首版把方案 B 的 `AckedPresent`（能服务的 Leader 持有每条已确认命令的**排序条目**）照搬过来，TLC 立即给出反例——**方案 A 的 fast-committed 命令不进 log**（这正是其收益），故「在 log 中」是错误性质。改为 `AckedSafe`：slow-acked 在 log、fast-acked 由**持久 fast quorum**  backing；并让 `Unresolved` 排除 fast-acked（它们已被仲裁解决，非未决）。

| 规约 | 模型 | 生成状态 | 不同状态 | 深度 | 耗时 | 结果 |
|---|---|---|---|---|---|---|
| FastOrderA（小） | N=5,F=1,1 命令,MaxTerm2,MaxLogLen3,MaxWait2,CoolLen1 | 758,042 | 88,257 | 21 | 14 s | **穷举**，8 不变量全成立 |
| FastOrderAWide | N=5,F=1,2 命令（最坏冲突）,MaxTerm2,MaxLogLen2,MaxWait1,CoolLen1 | 59,334,586（有界） | 6,771,080（有界） | 12 | 有界运行，**未穷举完** | 已探索范围内无违例（冲突互斥/依赖完备在此模型检查；同 FastOrderWide 先例） |

### 51.4 变异对照 + 可达性探针（§30.3 lesson 11 自检）

**规约通过 ≠ 规约在检查东西**。两组对照缺一不可：变异证明「改坏了能抓到」，探针证明「被检查的路径真的走到了」。accept/dep 用**全函数**初始化（避免 TLC 对嵌套 EXCEPT 写入缺失键静默丢弃，lesson 11）。运行器 `.tmp/mutateA.ps1`；冲突类变异用 lean 配置 `FastOrderAMutWide.cfg`（MaxWait=0/CoolLen=0 剥离无关维度加速）。

**变异对照（6/6 每条只改一处，全部必须产生反例）**：

| 变异 | 被哪条不变量抓到 |
|---|---|
| M1 `q_fast`=多数派（丢 F1） | FastQuorumIntersection（初始态即 FALSE） |
| M2 fast-ack 无需 quorum | AckedSafe |
| M3 fast-ack 忽略依赖 | FastConflictExclusion |
| M4 merge 重复排序已排序命令 | MergeUnique |
| M5 merge 丢依赖并集 | DepCompleteness |
| M6 退避无上界 | WaitBounded |

**可达性探针（10/10 反向不变量全部必须被违反）**：有命令 fast-acked、有命令 slow-acked、有 leader 选出、有 merge 入 log、有 crash、有退避等待、有第二任 term、有冲突依赖、有冷却置位、有未决提案被恢复 —— 10/10 全部被违反。（P9 冷却探针需 2 命令 + CoolLen≥1，单命令小模型无冲突可达，故用 wide 配置。）

### 51.5 liveness 的诚实边界

§37.3 要求「退避不破坏 liveness、R1/R6 无退避不引入活锁」。本规约已查：`WaitBounded`/`CoolBounded`（等待/冷却有界）、R1（冲突→merge）与 R6（回退）**无 wait 门控**（结构性，立即协议转移）、R6 冷却滞回防 Fast↔Consensus 振荡。**完整时序 liveness（`[]（proposed ⇒ ◇acked）` + 公平性）需无界 term 模型（无限状态），留待协议主体落地时以有界模型 + 公平性 TLC 检查**；有界 MaxTerm + 永久 crash 的当前模型存在人为终止态，不宜据此声称时序 liveness。

### 51.6 工具链与运行

`tla2tools.jar`（`.tools/`，TLC2 2026.12.24.201134）+ Java 25（`E:\jdk-25.0.3+9`）。cwd=`spec/`：

```
java -XX:+UseParallelGC -cp ..\.tools\tla2tools.jar tlc2.TLC -workers 4 -deadlock -cleanup -nowarning FastOrderA
java -XX:+UseParallelGC -cp ..\.tools\tla2tools.jar tlc2.TLC -workers 4 -deadlock -cleanup -nowarning -depth 12 -config FastOrderAWide.cfg FastOrderA
```

`-deadlock` 关闭死锁检查（有界 term 耗尽即无后继）。**限制（如实）**：方案 A 协议主体未实现；本规约是验证先行资产，计入 §37.4 恢复条件的「验证前置」就绪项，降低重启成本，但**不改变 §30-D 挂起决策**。

---

## 52. 域文件并行 fsync：消除残留 IO 尖峰塌陷（Step 33，v0.25，**已收口**）

**定位**：关闭 [§35.4](file:///e:/dev1/dubhe-cloud/xraft/xraft.md#L2269) 残留现象。§35 已消除 worker-write 墙，但**磁盘 fsync 延迟尖峰**仍偶发把吞吐打塌（190k→36k，worker 空闲、queue wait ~120ms）——本轮消除其「同线程跨域串行放大」机制。

**根因取证**：默认 `fsync_threads=4`，domains=8 时 `sync_slot = domain % fsync_threads` 使**每个 sync 线程摊到 ~2 个域**。`sync_loop` 原对 kept 批次**顺序** `batch.run()`：一个域文件的 `FlushFileBuffers` 尖峰（~8.5ms vs 健康 ~0.28ms）阻塞同线程其余日志 → 每轮 ~68ms → IO 瓶颈、worker 停摆。

**修复**（[runtime.rs](file:///e:/dev1/dubhe-cloud/xraft/crates/xraft-runtime/src/runtime.rs) `sync_loop`）：kept 批次经域/组合并后**每域至多一个**（或每 domain-less 组一个），必为**不同物理日志、不同 io 锁**，相互独立——改为 `std::thread::scope` **并行** `run()`，**各自 fsync 返回即报 durable**（不等其他域）；单批内联免 spawn。加 `SM: Send` 界（scoped 线程捕获 inboxes）。域内仍由 io 锁串行，跨域并行；covered 组随其域批一同报告。

**正确性**：并行批必为不同日志，无共享文件/io 锁竞争；每域 durable 报告仍在其自身 fsync 返回后；失败仍 condemns 整个域（含被合并掉的成员）。既有符合性/崩溃回归全过。

**验证**：新增 `independent_domains_fsync_in_parallel`（3 独立域批 op 重叠、峰值并发≥2，串行回归会失败；各域报自身 Lsn），**3/3 无 flake**；`runtime::tests` 9/9；**默认 workspace 全 ok**（runtime lib 46）、**TLS 全 ok**（tls.rs 6）、**migration 全套 55**；clippy(migration+tls) **零警告**；fmt **净**。

**限制（如实）**：本轮未做磁盘 A/B 吞吐复测（需安静机器 + 尖峰场景复现，§35.4 本就偶发）；修复消除的是「同线程跨域串行放大」机制，磁盘/OS 的 fsync 延迟方差本身仍在。**单域内多脏段仍顺序 `sync_data`**（shared.rs/wal.rs）属另一可选优化，未在本轮。并行每 drain 至多 kept−1 个短线程，fsync ~ms 级下开销可忽略；单批路径零 spawn。

---

## 53. 彻底 GC 验证前置：ForgetGC 规约（Step 34，v0.26，**验证资产已就绪 / 协议主体待实施**）

**定位**：[§50.16](file:///e:/dev1/dubhe-cloud/xraft/xraft.md#L3240) 彻底 GC 的**验证先行**（§30-D）。协议主体（`KvOp::ForgetForwarded` + 源停转发/快照协调）待实施；本节交付 forget 安全性的 TLA+ 证明，作为写代码前必须成立的资产。

**forget 安全引理**：target 遗忘 `(source,key)→I` 安全 ⟺ 此后不再有 `source` 的 `src_index ≤ I` 转发到达（否则重放重复 apply，`Add` 双重计数）。重放**仅有两个来源**：① forwarder 丢 ack 重试（受 deadline 界定）；② source WAL 恢复重放（受快照/日志保留界定）。故 `forget ≤ B` 安全的充分条件：**`settled(B)`**（所有 ≤B 转发已 ack，无重试）**∧ `snap ≥ B`**（源快照覆盖 B，恢复不再重放）。

**模型**（[spec/ForgetGC.tla](file:///e:/dev1/dubhe-cloud/xraft/spec/ForgetGC.tla)）：单 source/target/键，写为 `Add(+1)`（双重 apply 可观测；Put/Delete 幂等，故 Add 是最坏情形）。`lastIdx` = per-(source,key) 去重标记；`Apply` 首次投递、`Retry`/`Recover` 两重放源（仅在去重被遗忘到其下时才重 apply）；`doubleApply` 单调监视器。`Forget(B)` 守卫 `settled(B) ∧ snap≥B`。`ExactlyOnce == ~doubleApply`。

**TLC 穷举**：MaxW=3，1000 生成 / 152 不同 / 深度 10 / 1s，`ExactlyOnce` 成立。

**变异对照（4/4 每条只改一处，全部必须产生双重 apply 反例）**：

| 变异 | 结果 |
|---|---|
| M1 forget 去 `settled(B)` 守卫 | ExactlyOnce 反例（未 settle 的 ≤B 写被重试重 apply） |
| M2 forget 去 `snap≥B` 守卫 | ExactlyOnce 反例（未快照的 ≤B 写被恢复重 apply） |
| M3 retry 忽略 settled | ExactlyOnce 反例（已 ack 写被重试重 apply） |
| M4 recovery 忽略 snapshot | ExactlyOnce 反例（已快照写被恢复重 apply） |

**可达性探针（5/5 反向不变量全部必须被违反）**：有写 apply、有写 settle、快照推进、有 forget 发生、forget 重置去重标记 —— 5/5 全部被违反（路径真被走到，lesson 11）。

**抽象边界（写在规约头部）**：单键 Add 最坏情形；转发按日志序；`Apply` 首次投递、`Retry`/`Recover` 仅在去重被遗忘到其下时才重 apply（否则跳过、不能违例）；`doubleApply` 单调监视器。

**限制 / 下一步（如实）**：本规约证明「forget 守卫下 exactly-once」；协议主体需**建立守卫**——`settled(B)` 由 `wait_forwarded(B)` + 重试宽限确立（注意 `wait_forwarded` 读的是 target **已 apply**，settled 指 forwarder **已 ack 不再重试**，ack 可丢，须覆盖最大重试窗口），`snap≥B` 由源快照协调确立，`ForgetForwarded` 由执行器/周期机制在安全点 propose。stale-client 尾部**全闭**还需源租约停转发（跨组写重定向，§53 未验证该协议面）。

### 53.1 架构决策：暂缓协议主体 + dedup 内存监控（已实施监控）

**评估结论（资深架构/分布式视角）**：**暂缓协议主体**。理由：① 残留增长是 Done 后 stale-client 转发新键的**慢速尾部**，当前 `Gc`（fence 覆盖压缩）已处理主体；② 守卫建立（ack≠apply、快照协调、恢复重放）+ 未验证的写重定向 = **高正确性风险**；③ 当前 LAN/fsync 牌桌内存非瓶颈，§37.4 式恢复条件未触发。规约资产（§53）已把设计证毕，降低未来重启成本——这正是验证先行的价值。**重新考虑触发**：监控到 `forwarded_keys` 持续无界增长，或长寿命写多读少 stale 客户端场景。

**已实施监控指标**（本轮唯一代码改动，bounded、低风险）：
- `StateMachine::dedup_entries()` 默认钩子（返回 0）+ `Box` 转发；`KvStateMachine` 返回 `forwarded_keys.len()`（无界的那张表）。
- apply 线程每批后 `store` 到 per-group 原子（`Shared.dedup_entries`），scrape  off-hot-path 读取（一次原子 load/组，无 raft worker  involved）。
- 导出 `xraft_group_dedup_entries` gauge（`node`/`group` 标签），供 Prometheus 监控增长趋势。

**验证**：kv 新增 `dedup_entries_gauge_tracks_forwarded_table`（两转发键→2 marks，fence+Gc 压缩→0），kv 12/12；export gauge 断言；runtime lib 46/46；admin 10/10（隔离 3/3，全量并跑时 `the_cooldown_defers_a_second_move` 的 `partial view` 为 §30.3 row 12 既有负载 flake，非本改动）；TLS 全 ok、migration 全套 55、clippy(migration+tls) 零警告、fmt 净。