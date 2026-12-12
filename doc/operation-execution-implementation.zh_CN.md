# rs-task operation 执行重构实施计划

设计基线为 [operation-execution-design.zh_CN.md](operation-execution-design.zh_CN.md)。本文用于后续获准实施时的主控调度。工作目录为 `rs-task` 仓库根，路径和命令均相对此根。验收面向设计 D1–D8 的首期范围。

## 调度图（必填）

| ID | 执行者 | 开发依赖 | 当前任务的写入范围 | 交付与审查时机 |
| --- | --- | --- | --- | --- |
| T0 | 主控 | 无 | `Cargo.toml`、`Cargo.lock`、`examples/operation_task.rs` 的初始入口及 `examples/operation_task/scenarios.rs` 的测试模块占位 | 固定依赖、共享文件布局和模块合同，检查后立即发布基线 |
| T1 | 服务 subagent | T0 基线 | 取消 context、service 登记和通知相关文件、该模块测试及 `tests/operation_cancel_tests.rs` | 最迟在 T4 接入前暂验 |
| T2 | 适配器 subagent | T0 基线 | `examples/operation_task/external_job.rs` | 适配器合同、协议测试与报告，合入后解锁 T4 |
| T3 | 测试 subagent | T0 基线 | `examples/operation_task/scenarios.rs` | 先用冻结合同写场景，再在 T4 合入后跑真实链路 |
| T4 | 编排 subagent | T0 基线；T1、T2 合入后运行真实验证 | `examples/operation_task.rs`、`examples/operation_task/managed_handler.rs` | 可先用冻结合同起草，主控同一轮只授权一名入口写者；模块验证通过后移交 |
| T5 | 主控，另委托只读核验 | T1–T4 交付合入 | 集成修复由原作者按原写目录负责；主控持有 Cargo 与验收记录 | 完成真实链路、兼容性验证和交付报告 |

## 任务拓扑依赖图（必填）

```mermaid
flowchart TD
    T0["T0 依赖与合同"]
    T1["T1 服务取消通知"]
    T2["T2 外部作业适配"]
    T3["T3 场景验收"]
    T4["T4 参考 handler"]
    T5["T5 集成与发布前验收"]
    T0 --> T1
    T0 --> T2
    T0 --> T3
    T0 --> T4
    T1 -->|运行验证| T4
    T2 -->|运行验证| T4
    T1 --> T5
    T2 --> T5
    T3 --> T5
    T4 --> T5
```

## 主控执行规则

1. 记录设计文件版本、`git rev-parse HEAD`、工作区状态、Rust 工具链、任务轮次及 agent 所在 worktree。各工作树使用同一 T0 基线，有提交授权时复用提交，否则在已记录的相同 HEAD 上应用同一份基线补丁。保留用户已有更改；提交、推送及工作树删除按本轮实际授权执行。
2. T0 后并发派 T1、T2、T3。若还有空闲槽，可派 T4 起草编排。T1/T2 完成临时实现时，只要合同稳定，T3 可以继续编写场景。编译依赖另一模块的任务在集成树复验，报告直接标明暂使用何种替身或尚未执行的部分。替身不得进入参考示例的运行路径。
3. 每次派发附带任务 ID、轮次、基线、绝对 worktree 路径、允许写入的文件、适用设计条款和验收命令。接口变更由主控统一登记并通知消费者，随后重跑受到影响的用例。工作区与任务交付分开登记，旧轮次消息只作为历史证据。
4. 交付需带变更清单、提交或可应用差异、已运行命令及退出码、场景结果、剩余问题和集成依赖。主控核对差异、源文件边界和运行证据；作者退出只代表交付待审。出现返修时保留第一份失败日志，更新任务轮次。共享文件冲突或跨模块合同变化由主控先协调，再交回原作者。
5. 按 `待派 → 开发 → 待审 → 暂验 → 已集成` 更新任务；缺少依赖时标明具体接口、负责人和解锁条件。主控检查可派工作或待审交付后再等待。最终矩阵只在集成树运行，重型 Cargo 验证顺序执行并共享同一锁文件。

## T0 建立可复用的依赖基线

**设计条款 D1、D8。** 检查 `Cargo.toml`、`Cargo.lock`、`.github/workflows/ci.yml` 及本地 rs-operation 清单。先执行 `cargo check --locked --no-default-features`，保存基线输出。按现有 Cargo 布局加入以下配置，提交只涉及本次依赖的锁文件变化。

```toml
[dependencies]
qubit-operation = { version = "^0.3.1", optional = true }

[features]
operation = ["dep:qubit-operation", "tokio/macros"]

[[example]]
name = "operation_task"
path = "examples/operation_task.rs"
required-features = ["operation"]
```

用最小 `fn main() {}` 作为 T0 可编译入口，由 T4 完整替换。同时建立空的 `examples/operation_task/scenarios.rs`，T0 交付后移交 T3，使 T4 能在 T3 场景交付前完成编译和模块测试。运行 `cargo check --no-default-features --features operation --example operation_task` 生成锁定结果，再以 `--locked` 重跑。用 `cargo tree --locked --no-default-features -e normal` 检查默认依赖图没有 `qubit-operation`，用 `cargo tree --locked --features operation -i qubit-operation` 保存启用时的版本和来源。若发布包缺少设计依赖的 API，记录冲突并继续接口可独立验证的工作；本地 path patch 只用于诊断，放行需要发布依赖上的真实验证。

主控向各 subagent 发布以下模块合同。示例模块为同一 binary 的私有实现，`pub(super)` 仅供同级模块调用。

| 接口 | 提供方及消费者 | 合同 |
| --- | --- | --- |
| `TaskContext::wait_cancel_requested(&self)` | T1 → T4 | feature 内公开的 async 方法，输出 `()`，按 attempt 广播协作取消。 |
| `ExternalJob::new(runtime: tokio::runtime::Handle, input: ResourceRef<Vec<u8>>, gates: Arc<AttemptGates>) -> Arc<Self>` | T2 → T4 | 实现 `PreparedExternalOperation<(), TaskRunError>` 和 `OperationControl`。new 仅持有输入，activate 才启动；abandon 归还未启动输入。 |
| `AttemptGates::new() -> Arc<Self>` | T2 → T3、T4 | 每个 attempt 独占一份。下文给出门闩字段与事件时序；测试根据事件推进。 |
| `ManagedHandler::new(manager: AsyncOperationManager, attempts: Arc<Mutex<Vec<Arc<AttemptGates>>>>) -> Self` | T4 → T3 | 使用 `std::sync::Mutex`。每个运行中的 attempt 只取与 `context.attempt() - 1` 对应的门闩。首期每个 handler 实例服务一条试点任务，资源竞争用单独的探针 kind。 |
| `fixture(manager: AsyncOperationManager, gates: Vec<Arc<AttemptGates>>, max_attempts: NonZeroU32) -> Result<(TaskExecutionService, TaskRequest<ManagedPayload>), Box<dyn std::error::Error>>`（async） | T4 → T3 | 真实 memory store、协作取消注册、以 `RetryPolicy::new(Duration::from_millis(1), Duration::from_millis(1))` 固定正重试延迟、单 CPU 配额、至少两个 running 席位。只构造和返回服务与请求。另注册占用一个 CPU slot 的探针 handler。 |
| `probe_request() -> TaskRequest<ManagedPayload>` | T4 → T3 | 路由到探针 kind，请求一个 CPU slot；执行后立即成功。 |

`AttemptGates` 字段均为 `tokio::sync::watch::Sender<bool>`，初值 false。开启方法可共用 `send_replace(true)`，等待使用 `subscribe().wait_for(|ready| *ready)`。门闩只从 false 单调变为 true。

| 字段 | 发布方 | 意义 |
| --- | --- | --- |
| `activated`、`stop_seen`、`input_released`、`domain_settled` | T2 | Tokio 作业启动、收到实际 stop、输入引用 drop 后发布释放、领域报告已经发布。 |
| `allow_outcome`、`allow_input_release`、`allow_domain_settlement`、`allow_cleanup` | 场景驱动方 | 许可自动化场景推进，每个许可只控制对应阶段。 |
| `parent_outcome_seen`、`cleanup_started`、`cleanup_finished` | T4 | 已消费父结果、清理开始、清理实际结束。 |
| `retryable_failure` | 场景驱动方 | 根体在子结果成功时返回业务错误；在开始 attempt 前设置。 |

为了检查资源释放顺序，领域结算与本地清理可以并行发生，它们各自有独立门闩。每个任务先审查声明的接口与写入范围；精确的 Rust 内部字段和控制函数由所属 subagent 决定。

## T1 协作式取消等待

**设计条款 D1、D2。** 修改 `src/handler/typed/typed_task_context.rs`、该目录 `mod.rs`，新增 `src/handler/typed/attempt_cancellation.rs`；修改 `src/service/typed_task_execution_service.rs` 和其 `internal/{typed_service_core,service_runner,mod}.rs`，可在同目录新增 `attempt_cancellation_guard.rs`。同步更新 `src/tests/handler/typed/prepared_task_tests.rs` 的内部构造调用。测试新增 `tests/operation_cancel_tests.rs`，整个测试入口受 feature 控制。

1. 先在取消状态单测覆盖「发布时没有订阅者」「两个订阅者」「先 drop pending future 然后重新等待」「直接写 raw flag 不通知 watch」。用一次 poll 或门闩判定 pending，在外层加超时诊断。实现 `AttemptCancellation` 持有旧 flag；watch 字段和等待方法仅在 feature 下编译。关键逻辑如下，服务协作取消和回读走同一入口。

   ```rust
   fn request(&self) {
       self.flag.store(true, Ordering::Release);
       #[cfg(feature = "operation")]
       self.requested.send_replace(true);
   }

   #[cfg(feature = "operation")]
   async fn wait_requested(&self) {
       let mut receiver = self.requested.subscribe();
       let _observed = receiver.wait_for(|requested| *requested).await;
   }
   ```

2. runner 在读 store 前登记状态和作用域 guard。guard drop 只移除当前 `(id, attempt)` 项，必要时用 `Arc::ptr_eq` 校验仍是自己登记的状态。以显式 drop 保持正常路径在释放执行配额前移除。补覆盖回读报错及 panic 的断言，同一 attempt 并发取消能看到最终信号。回读为 true 时保留旧 flag 更新，watch 的发布还要检查 attempt 一致且模式 Cooperative。模式来自对应注册 descriptor；准备过程不存在 descriptor 时沿用现有失败路径。
3. 在服务的 Cooperative 分支用 `request()` 替代原 `store(true)`。首次取消要等待 store CAS 成功；遇到已持久化的协作取消，可以向仍在登记的该 attempt 重发 `true`，再返回原结果。原 ExternalHook 与 Unsupported 分支保持原行为。在 context 中公开委托等待，文档明确 raw flag 的合同及可多次等待。
4. 集成测试让 handler 用门闩推迟开始等待，主线程先调用多次 cancel 并读取持久化摘要，放开订阅后要求两个等待者都返回。另建 Unsupported 和 ExternalHook handler，验证在其原有取消路径执行后，新等待依然 pending，并主动放开 handler 完成。用独立状态单测验证不同 attempt 相互隔离；用现有尝试编号测试覆盖服务集成。
5. 自验运行 `cargo test --locked --features operation --test operation_cancel_tests`、`cargo test --locked --features operation --lib`、`cargo test --locked --no-default-features --test typed_service_tests`。交付 console 输出与取消登记的错误路径审查。

## T2 模拟 Tokio 扫描作业及外部协议

**设计条款 D3、D4。** 只写 `examples/operation_task/external_job.rs`。参考 sibling 的 `tests/v03_lifecycle_tests.rs` 中 External 与独立事实用例。用 `Mutex` 保护一份短时状态，保存 ID、激活/废弃标志、首个 stop、独立事实和 typed outcome 槽。每个被独立轮询的事实有自己的 waker。在同一锁内检查 ready 或记录 waker，发布时取出 waker，解锁后唤醒。manager 在已 bind 的作业上读取 snapshot；用 `Option<OperationId>` 保存认领前状态。

1. 实现单次绑定与激活。activated 之后的 Tokio future 独占 `ResourceRef<Vec<u8>>`；调用 `runtime.spawn` 前从适配器的未开始输入槽取走引用。abandon 取出并 drop 原引用，不 spawn。每个回调都在返回前解除同步锁。
2. `request_stop` 保存首次原因并通知 Tokio 作业，必要时可在 activate 前被调用。Tokio 作业等待 outcome 门闩或停止，收到停止时先发布 `stop_seen`，直接发布 Stopped typed result 及相同 kind 和 ID 的摘要。正常作业由 outcome 门闩许可成功。分别发布 outcome 后等待 input 门闩，drop 输入，写 `ChildRelease` 并通知 `input_released`；再等待 domain 门闩发布同 ID 的 `SettlementReport`。报告的状态为 `Released`，所辖集合与计数如实填写，空集合全部为 0 且无截断。领域结算不可提前从 typed outcome 推导。
3. 至少写以下适配器验证，放在同文件测试模块。合法 stop 在 activation 前仍被作业观测到；认领两次得到 `AlreadyBound`；abandon 接受后不会运行作业并归还输入；早期 outcome ready 时 release 与 settlement 都 pending，随后分别唤醒且 typed outcome 只能取一次。用真实 manager 获得合法 OperationId，把未 start 的 claim/abandon 边界与运行后的场景分开验证。禁止用 `thread::sleep` 衔接步骤。
4. 先保留独立协议测试的提交。T4 挂接模块后运行 `cargo test --locked --features operation --example operation_task external_job::tests`，成功后交主控核查报告 identity、waker 注册和 handle 所有权。

## T3 可重复的服务级场景

**设计条款 D5–D7。** 只写 `examples/operation_task/scenarios.rs`。每个测试使用新的 manager、memory store 和门闩，外层超时只作为失败上限。超时输出 task summary、门闩位置以及可用的 operation 快照。用 watch 等待正向里程碑；对短期不变条件，以已经到达的门闩和明确的资源观测点为依据。不得把固定睡眠结束视为释放或关停证明。

| 测试名 | 驱动顺序 | 必须断言 |
| --- | --- | --- |
| `cancel_holds_resources_until_cleanup` | submit → activated → cancel → stop_seen → parent_outcome_seen → 提交 1 CPU 探针 → 分别开 input、domain、cleanup | 每个阈值处原任务仍是 Running 直至结算。探针经调度扫描且仍未开始，CPU 归还后两个任务完成，原任务 Cancelled。 |
| `drain_waits_for_managed_attempt` | 等 activated 后在 Tokio spawn service.shutdown，确认关停已阻止新 submit；依次开放 outcome、input、domain，保留 cleanup 门，随后开 cleanup | manager 保持启动，服务在清理门关闭时仍排空中，打开后 shutdown 返回，再 drain manager。 |
| `retry_starts_only_after_settlement` | 设置 attempt 1 的 retryable_failure，成功子作业，卡住清理，之后释放并正常完成 attempt 2 | 清理完成前 summary 的 attempt 仍为 1，attempt 2 未 activated；完成后确实启动 2，终态 Succeeded。 |
| `cancel_after_outcome_suppresses_retry` | 同上一条制造可重试根结果；等 parent_outcome_seen 再 cancel，打开清理门 | pending 期间持久化取消；原业务失败保留且最终 Failed，第二次 attempt 未启动。 |
| `rejected_root_does_not_activate_job` | 先关闭 manager admission，再提交服务任务 | 最终 Failed，类别 operation_admission，无 activated 和重试，服务配额可供探针使用。 |
| `rejected_child_does_not_activate_job` | manager 容量仅容纳根，预先打开 allow_cleanup，再提交同一 handler | 根结算并可退出，类别 operation_admission，作业未启动。 |

第一条以探针 `Blocked` 的实际观测证明已扫描。若当前引擎用其他状态表示容量不足，主控需确认源码并用可观测的调度扫描信号替代，保留负向断言的因果解释。取消与关停分为两个测试，以便探针能在服务仍接纳调度时证实配额归还。互相依赖的异步句柄要保留到结尾。测试超时后应使门闩可打开并收拢可收尾的任务；不得为测试便利把超时代码放到生产执行路径。T4 已挂接后执行 `cargo test --locked --features operation --example operation_task scenarios::`，并交付每条场景的时序证据。

## T4 参考 handler、清理和示例入口

**设计条款 D1、D3、D5、D6。** 替换 `examples/operation_task.rs`，新增 `examples/operation_task/managed_handler.rs`，入口通过 `#[path = "..."]` 声明这些文件及 `#[cfg(test)]` 的 scenarios 模块。参考 `examples/task_service.rs` 的 codec 注册、ID 生成与 typed builder。fixture 使用本地 payload model ID 和 JSON codec，导出 T0 合同。目标任务请求以及 probe request 的 `resource_limit.cpu_slots` 都设为 1；异步服务允许至少两个运行席位，以区分并发席位限制与 CPU 容量不足。

1. handler 在 Tokio 上先确认服务取消信号，再以 `try_submit` 提交唯一根 operation。启动前检查可对等待 future 做一次非阻塞 poll，例如 `context.wait_cancel_requested().now_or_never().is_some()`，不消费后续通知。捕获显式 runtime handle，root 内登记模拟临时输入和实现 `AsyncCleanup<Vec<u8>>` 的策略。使用 root 的 `resource_scope(...)` 与 `manage_with`，把资源引用交给 external job。清理等待 `allow_cleanup`，实际 drop 后才发布 `cleanup_finished` 和返回 `CleanupOutcome::Released`。cleanup future 只用运行时无关的等待原语。
2. root 在父视图上尝试提交唯一 Required child，消费 child outcome 后才返回。保留 root handle 于 Tokio task。子接纳失败时 drop 未交付的作业输入，通过 `operation_admission` 返回 root 业务错误，然后等待 root 清理。对 `AdmissionError` 只记录有界诊断。经理容量必须有容纳嵌套执行的余量，试点不使用等待式提交。
3. 等待逻辑使用独占可变 handle。先用 `tokio::select! { biased; ... }` 让已就绪的结果优先于同时就绪的取消。通过词法块退出等待 future 后再调用 handle 的 `request_stop`，避免同时可变与不可变借用。取消分支只触发一次，然后再次等待结果。消费结果后保存 root snapshot 的 stop reason，并发布 `parent_outcome_seen`；随后等待 settlement。取消分支不得取消等待结算的所有者。不要使用 `run_and_settle` 隐藏这些观察点。
4. 实现释放证据检查，并在分类前执行。定义只读递归函数，结构如下。

   ```rust
   fn tree_released(report: &SettlementReport) -> bool {
       report.all_released()
           && !report.children_truncated
           && report.children.iter().all(|child| tree_released(&child.settlement))
           && report.external_settlement.as_deref().is_none_or(tree_released)
   }
   ```

   证据缺失时输出一次由 `(TaskId, attempt, operation_id, status)` 组成的定长诊断，并在保持 handle 所有权的 future 中保持 pending。对这一 fail-closed 分支用人工构造的截断报告、子恢复报告和外部转移报告做分类测试，完整释放才得到 true。禁止用运行时间上限改写成 `Released`。这项限制在示例的模块文档写明。
5. 依设计表实现结果分类。ChildFailed 的 Stopped 特例同时核对本地已发起 stop、父快照 UserCancelled、唯一子摘要 Stopped 及 `stop_seen`；其他子失败保持 `operation_child_failed`。覆盖条件缺失时仍为不可重试失败的测试。既有服务继续负责错误界限、CAS 和重试，根成功数据只有拥有所有权的输出。
6. binary 演示按里程碑提交、请求取消、放行输入与清理、等待终态并依序 drain。以 `cargo run --locked --features operation --example operation_task` 验证退出码 0，输出可识别的「已请求停止」「输入已释放」「任务 Cancelled」阶段。执行 `cargo test --locked --features operation --example operation_task` 集成 T2/T3 测试。

## T5 集成、差异审查与验收

**设计条款 D1–D8。** 主控以 T0 为基线，先合入 T1/T2，再装配 T4 和 T3。请只读审查者对照设计独立检查取消 CAS 顺序、所有权和失败路径、停止与结果竞争、报告递归、重试时序和默认 feature 依赖图。把具体问题按文件交回对应 subagent，审过的补丁合入后重跑受影响用例。

从合入树依次运行并记录退出码与失败数：

```bash
git diff --check
cargo fmt --all -- --check
cargo check --locked --no-default-features
cargo test --locked --no-default-features --lib
cargo test --locked --no-default-features --test typed_service_tests
cargo test --locked --features operation --test operation_cancel_tests
cargo test --locked --features operation --example operation_task
cargo run --locked --features operation --example operation_task
cargo check --locked --all-features --all-targets
cargo test --locked --features sqlite,operation --test typed_service_tests
cargo test --locked --features sqlite,operation --test sqlite_task_store
cargo test --locked --features sqlite,operation --test process_crash_tests
```

默认图应没有 operation 正常依赖，开启图应出现已锁定的发布包。检查示例和场景测试在有效的 feature 组合进入验证任务；若仓库现有 CI 未覆盖 feature 下的 example 测试，主控记录具体缺口并在首次发布验证中显式运行该命令。Windows SQLite 以现有 CI job 或实际 Windows 运行结果为准。若环境阻止某项验证，保留实际错误与影响范围，区分待验证和已通过。

| 设计约束 | 主责 | 放行证据 |
| --- | --- | --- |
| D1 默认构建与持久化兼容 | T0、T1、T5 | 依赖树、默认与全 feature 检查、无 schema/公开 trait 签名差异 |
| D2 可靠的协作取消桥接 | T1 | 迟订阅、多等待者、原模式、重试隔离、CAS 顺序与登记清理 |
| D3 单父、显式子与运行时归属 | T2、T4 | 接纳拒绝无作业启动，外部作业由明确的 Tokio handle 启动 |
| D4 独立的结果、输入释放、领域结算 | T2、T3 | 各事实独立的协议测试及受控门闩顺序 |
| D5 结算与结果分类 | T3、T4 | 子失败分类、报告递归、成功/取消/失败与重试时序 |
| D6 服务与 manager 排空 | T3、T4 | 真实关停测试及示例 drain 顺序，跨进程限制记录 |
| D7 受控验收路径 | T1、T2、T3、T4 | 取消、容量、清理、接纳、重试、关停场景均实际执行 |
| D8 发布验证、回退与边界 | T0、T5 | 验证矩阵、锁文件来源、受控 provider 局限与回退说明 |

最终交付记录包含实际集成位置、验证命令和结果、独立审查结论、默认路径和试点特性的边界，以及未跑的平台或生产 provider 场景。若试点回退，先停止为新任务选用参考运行路径，再待已接纳 attempt 结算，之后关闭 feature。
