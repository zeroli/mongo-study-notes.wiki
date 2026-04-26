## MongoDB Executor 框架深度分析

`executor/` 目录实现了 MongoDB 的**异步任务执行和远程命令调度框架**，是 mongod/mongos 节点间通信的核心基础设施。整个框架采用**分层解耦**设计，从上到下分为四大层次。

---

### 一、整体架构总览

```
┌─────────────────────────────────────────────────────────┐
│                    上层业务代码                            │
│          (Replication, Sharding, Aggregation)             │
├──────────────┬──────────────────────────────┬────────────┤
│  AsyncRPC    │  TaskExecutorCursor          │ Hedging    │
│  sendCommand │  (远程游标管理)               │ (投机执行)  │
├──────────────┴──────────────────────────────┴────────────┤
│                   TaskExecutor (抽象层)                    │
│   ┌──────────────┬──────────────┬───────────────────┐    │
│   │ ThreadPool   │ Scoped      │ PinnedConnection   │    │
│   │ TaskExecutor │ TaskExecutor│ TaskExecutor       │    │
│   └──────────────┴──────────────┴───────────────────┘    │
├──────────────────────────────────────────────────────────┤
│               NetworkInterface (网络抽象层)                │
│                  NetworkInterfaceTL                       │
├──────────────────────────────────────────────────────────┤
│               ConnectionPool (连接池)                     │
│          ConnectionPool::SpecificPool (per-host)         │
│               connection_pool_tl (TransportLayer适配)     │
├──────────────────────────────────────────────────────────┤
│              TransportLayer / AsyncDBClient               │
└──────────────────────────────────────────────────────────┘
```

---

### 二、核心抽象层 — `TaskExecutor`

**文件**: task_executor.h、task_executor.cpp

`TaskExecutor` 是整个框架的核心抽象类，继承自 `OutOfLineExecutor`，提供：

| 能力 | API | 说明 |
|------|-----|------|
| **任务调度** | `scheduleWork()` / `scheduleWorkAt()` | FIFO 异步执行回调，支持延迟调度 |
| **事件机制** | `makeEvent()` / `signalEvent()` / `waitForEvent()` | 电平触发（level-triggered）事件，只能触发一次 |
| **远程命令** | `scheduleRemoteCommandOnAny()` | 向远程 MongoDB 节点发送命令 |
| **取消与等待** | `cancel()` / `wait()` | 取消回调（仍会执行，但标记 canceled）或阻塞等待完成 |
| **生命周期** | `startup()` / `shutdown()` / `join()` | 状态机：preStart → running → joinRequired → joining → shutdownComplete |
| **定时器** | `sleepUntil()` / `sleepFor()` | 返回 `ExecutorFuture`，支持 `CancellationToken` |

关键类型定义：
- **`CallbackFn`**: `unique_function<void(const CallbackArgs&)>` — 普通回调
- **`RemoteCommandCallbackFn`**: `std::function<void(const RemoteCommandCallbackArgs&)>` — 远程命令回调
- **`CallbackHandle`** / **`EventHandle`**: 不透明句柄，用于引用已调度的回调/事件

---

### 三、TaskExecutor 实现变体

#### 3.1 `ThreadPoolTaskExecutor`
**文件**: thread_pool_task_executor.h、thread_pool_task_executor.cpp

**核心实现**，组合一个 `ThreadPoolInterface`（线程池）和一个 `NetworkInterface`（网络层）：

- 内部维护三个工作队列：
  - `_poolInProgressQueue` — 正在线程池中执行的任务
  - `_networkInProgressQueue` — 正在等待网络响应的任务
  - `_sleepersQueue` — 延迟调度的定时任务
- 调度远程命令时：先放入网络队列，通过 `NetworkInterface::startCommand()` 发出，响应回来后再放入线程池队列执行回调
- 使用 `Mutex` + `condition_variable` 保护状态机转换

#### 3.2 `ScopedTaskExecutor`
**文件**: scoped_task_executor.h、scoped_task_executor.cpp

RAII 包装器，**析构时自动取消所有未完成操作**。核心设计：
- 包装底层 `TaskExecutor`，代理所有方法
- 跟踪通过此 executor 发出的所有 `CallbackHandle`
- `shutdown()` 和 `join()` 只影响通过本 executor 派发的任务
- 事件相关操作（`makeEvent`、`signalEvent`、`waitForEvent`）直接透传

#### 3.3 `PinnedConnectionTaskExecutor`
**文件**: pinned_connection_task_executor.h、pinned_connection_task_executor.cpp

**连接固定执行器**，确保所有 RPC 操作通过**同一条底层网络连接**：
- 本地调度操作（`scheduleWork`、`makeEvent`）透传给底层 executor
- 网络操作（远程命令）全部通过同一 TCP/Unix Domain Socket 连接
- 整个生命周期只能与一个 host 通信
- 主要用于 `TaskExecutorCursor` 的 `pinConnection` 模式，保证游标操作在同一连接上执行

#### 3.4 `TaskExecutorPool`
**文件**: task_executor_pool.h、task_executor_pool.cpp

**执行器池**，解决单个 executor 的性能瓶颈：
- 维护多个 `TaskExecutor` 实例 + 一个固定 executor
- `getArbitraryExecutor()` 以轮询方式返回 executor，线程安全
- `getSuggestedPoolSize()` 根据系统核心数推荐池大小

---

### 四、网络层 — `NetworkInterface`

#### 4.1 `NetworkInterface` 抽象
**文件**: network_interface.h

为 `TaskExecutor` 提供网络能力的接口：

| API | 说明 |
|-----|------|
| `startCommand()` | 异步发送远程命令，通过回调返回响应 |
| `startExhaustCommand()` | 发送 exhaust 命令（持续接收流式响应） |
| `cancelCommand()` | 取消进行中的网络请求 |
| `setAlarm()` / `cancelAlarm()` | 定时器管理 |
| `leaseStream()` | 租借一条底层网络流供外部使用 |
| `waitForWork()` / `signalWorkAvailable()` | 与 TaskExecutor 的协调信号 |

定义了 `Counters` 结构跟踪：`sent`、`canceled`、`timedOut`、`failed`、`failedRemotely`、`succeeded`

#### 4.2 `NetworkInterfaceTL` — 基于 TransportLayer 的实现
**文件**: network_interface_tl.h、network_interface_tl.cpp

核心实现，集成 MongoDB 的 TransportLayer：

- **内部状态管理**：
  - `CommandStateBase` — 每个逻辑 RPC 的状态，持有 `RequestManager`
  - `RequestState` — 每个实际发出的网络请求的状态
  - `RequestManager` — 管理同一命令的多个请求（支持 hedging）
- **命令执行流程**：
  1. 从 `ConnectionPool` 获取连接
  2. 通过 `AsyncDBClient` 发送命令
  3. 接收响应，执行 `MetadataHook`
  4. 调用完成回调
- **支持 Hedging**: `maxConcurrentRequests()` 根据 `HedgeOptions` 返回最大并发请求数
- **FailPoint 注入**: `networkInterfaceDiscardCommandsBeforeAcquireConn`、`networkInterfaceHangCommandsAfterAcquireConn` 等用于测试

#### 4.3 `NetworkInterfaceMock`
**文件**: network_interface_mock.h

用于**单元测试**的 mock 实现，可精确控制：
- 模拟时间推进
- 手动调度网络响应
- 配合 `MockNetworkFixture` 提供声明式测试 DSL

---

### 五、连接池 — `ConnectionPool`

**文件**: connection_pool.h、connection_pool.cpp

按 `HostAndPort` 维护独立的连接子池（`SpecificPool`）：

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `kDefaultMaxConns` | `size_t::max` | 每 host 最大连接数 |
| `kDefaultMinConns` | 1 | 每 host 最小保持连接数 |
| `kDefaultMaxConnecting` | 2 | 每 host 最大同时建连数 |
| `kDefaultHostTimeout` | 5 分钟 | 空闲 host 池超时回收 |
| `kDefaultRefreshRequirement` | 1 分钟 | 连接刷新间隔 |
| `kDefaultRefreshTimeout` | 20 秒 | 刷新超时 |

关键接口：
- `ConnectionInterface` — 连接抽象（支持 `indicateSuccess`/`indicateFailure`）
- `TimerInterface` — 定时器抽象
- `ControllerInterface` / `LimitController` — 连接数控制策略
- `EgressTagCloser` — 支持按 tag 或 host 关闭连接（用于升降级场景）

**TransportLayer 适配**: connection_pool_tl.h 中的 `TLTypeFactory` 将 TransportLayer 的 reactor 和 `AsyncDBClient` 适配到连接池框架。

---

### 六、远程命令原语

#### `RemoteCommandRequest`
**文件**: remote_command_request.h

描述一个远程命令请求：
- `dbname` + `cmdObj` + `metadata` — 命令内容
- `timeout` / `timeoutCode` — 超时控制
- `Options` 包含 `HedgeOptions`（投机执行选项）和 `fireAndForget`
- `operationKey` — 用于远程 killOp
- `OperationContext*` — 用于审计和元数据传播

存在两个特化：`RemoteCommandRequest`（单 host）和 `RemoteCommandRequestOnAny`（多 host 候选）

#### `RemoteCommandResponse`
**文件**: remote_command_response.h

响应结构：`data`（BSONObj）、`elapsed`（耗时）、`status`、`moreToCome`（exhaust 标志）

---

### 七、AsyncRPC 高级框架

#### 7.1 `async_rpc::sendCommand()`
**文件**: async_rpc.h

**类型安全的远程命令 API**，基于 IDL 定义的命令类型：
- 接受 `AsyncRPCOptions<CommandType>`，包含命令、executor、取消 token、重试策略
- 返回 `ExecutorFuture<AsyncRPCResponse<CommandReplyType>>`
- 内部通过 `AsyncRPCRunner`（可注入的服务）执行

#### 7.2 `Targeter` 抽象
**文件**: async_rpc_targeter.h

- `resolve()` — 异步解析目标 host 列表
- `onRemoteCommandError()` — 反馈错误以更新拓扑视图
- 内置实现：`LocalHostTargeter`（localhost）、`AsyncRemoteCommandTargeterAdapter`（基于 ReadPreference）

#### 7.3 `RetryPolicy`
**文件**: async_rpc_retry_policy.h

重试策略抽象：
- `recordAndEvaluateRetry(Status)` — 判断是否重试
- `getNextRetryDelay()` — 获取重试间隔
- 内置 `NeverRetryPolicy`

#### 7.4 Hedged Async RPC
**文件**: hedged_async_rpc.h

**投机执行**：向多个节点同时发送请求，取最先成功的响应：
- `whenAnyThat()` — 自定义版本的 whenAny，支持条件过滤
- 配合 `HedgingMetrics` 收集投机执行统计

---

### 八、游标管理 — `TaskExecutorCursor`

**文件**: task_executor_cursor.h、task_executor_cursor.cpp

**同步 API 封装异步游标协议**：
- 管理远程游标的完整生命周期：初始命令 → getMore → killCursors
- **预取优化**：收到当前批次后立即异步获取下一批（`preFetchNextBatch` 选项）
- **连接固定**：`pinConnection` 选项使用 `PinnedConnectionTaskExecutor` 确保同连接执行

游标 ID 状态机：
- `< 0` — 初始请求尚未收到响应
- `== 0` — 游标关闭（完成或出错）
- `>= 1` — 游标在远端存活

---

### 九、Executor 包装器

| 类型 | 文件 | 用途 |
|------|------|------|
| `CancelableExecutor` | cancelable_executor.h | 为 `OutOfLineExecutor` 添加 `CancellationToken` 支持，用于 `ExecutorFuture` 链 |
| `InlineExecutor` | inline_executor.h | 无自有线程的执行器，需手动调用 `run()` 消费任务，使用 MPSC 队列 |
| `EgressTagCloserManager` | egress_tag_closer_manager.h | 管理所有 `EgressTagCloser` 实例，支持全局连接控制 |

---

### 十、构建依赖关系

从 SConscript 可以看出库的依赖层次：

```
task_executor_interface  ← remote_command
       ↑
scoped_task_executor     ← task_executor_interface + fail_point
       ↑
network_interface        ← task_executor_interface
       ↑
network_interface_tl     ← network_interface + connection_pool + transport_layer
       ↑
task_executor_pool       ← task_executor_interface + connection_pool_stats
```

---

### 十一、设计亮点总结

1. **接口与实现分离**: `TaskExecutor` 和 `NetworkInterface` 均为纯虚接口，允许 Mock 替换进行彻底的单元测试
2. **RAII 生命周期管理**: `ScopedTaskExecutor` 确保析构时清理所有未完成操作，防止资源泄漏
3. **Future/Promise 集成**: 全面使用 `ExecutorFuture` 和 `SemiFuture`，支持链式异步编程
4. **Hedging 支持**: 从网络层（`NetworkInterfaceTL`）到高层 API（`hedged_async_rpc`）的端到端投机执行
5. **连接固定**: `PinnedConnectionTaskExecutor` 解决了游标等需要会话亲和性的场景
6. **FailPoint 测试**: 丰富的 FailPoint 注入点，支持精确模拟各种故障场景 

Completed: *Write comprehensive analysis* (7/7)