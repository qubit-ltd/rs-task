# rs-task 复杂 handler 的 operation 执行重构设计

## 1. 目标与交付边界

一次 task attempt 可以产生多段生命周期不同的工作。以外部扫描为例，扫描端可以先接受取消并交付停止结果，稍后才停止读取上传文件。任务服务此时仍需保留文件和执行配额，直到读取方释放输入并完成清理。遇到可重试失败，同一原则适用，下一次 attempt 必须等到旧 attempt 的相关资源释放。

首期交付一个按需启用的取消等待 API 和一个走真实 typed service 的参考 handler。参考 handler 使用真实的 operation 管理器和本地受控的 Tokio 作业，演示父子停止、早期结果、输入释放和异步清理。业务 handler 可复用此模式。通用托管执行器、远端崩溃恢复和持久化结算状态属于后续设计，需有具体调用方及相应的释放证据。本文的约束以 **D1–D8** 标记，供实施计划验收。

## 2. 当前执行边界与方案选择

调度器先保留资源并启动 attempt。服务在 payload 解码后以 `(TaskId, attempt)` 登记取消标志，回读持久化取消意图，然后调用 `prepared.run(context)`。handler 返回后，服务移除取消登记、归还资源，再按当前 attempt 和版本更新任务状态。可重试失败还受取消意图、重试策略和次数约束。服务关停停止调度并等待 in-flight 归零，随后释放 store owner。参见 [run_one 与 finish](../src/service/typed_task_execution_service/internal/service_runner.rs) 和 [cancel](../src/service/typed_task_execution_service.rs)。

| 路径 | 权衡 |
| --- | --- |
| handler 显式接入父 operation，服务提供等待取消的能力 | 最先验证真实释放边界，复用现有 handler 返回与配额边界。首期采用。 |
| 按 handler 注册托管执行适配层 | 可集中处理结算、诊断和恢复，但需要冻结注册 API、停止模式及结果映射。等多个实际 handler 形成共同需求后再评估。 |
| 全部 handler 改由 operation 执行 | 需要重新处理 Tokio 运行时和双重配额，简单 handler 也承担迁移成本。 |

## 3. 职责与兼容性

**D1** 增设默认关闭的 Cargo feature `operation`，引入可选依赖 `qubit-operation = "^0.3.1"`，参考示例声明 `required-features = ["operation"]`。以发布包为验收依赖，本地 sibling 路径可用于诊断版本差异。feature 关闭时保留现有取消标志、执行和构建路径。feature 开启时，handler 自行选择是否使用等待 API 和 operation，不改变注册方式。保持 `TypedTaskHandler::run`、任务请求、SQLite schema、outbox、进度、重试策略、资源引擎和旧取消模式的契约。

- `rs-task` 持有 task/attempt 身份、取消意图和执行配额，决定持久化结果与重试。
- 应用持有 manager 和 attempt 的唯一父 handle，设置容量与作业的幂等约束，消费 typed outcome。
- `rs-operation` 管理父子停止、结果门控、输入释放与结算。operation ID 属于本地运行时，可以与 `(TaskId, attempt)` 关联诊断。
- 外部作业适配器负责真实释放证据。SDK 取消应答、本地 future 被丢弃、超时和连接断开均缺少这项证据。

## 4. 取消通知合同

**D2** 在 `operation` 下提供 `TypedTaskContext::wait_cancel_requested(&self)`，输出 `()`，为可多次调用的一次性通知。它反映协作式取消经服务持久化后的请求。保留 `is_cancelled()` 与 `cancellation_signal() -> Arc<AtomicBool>`，旧调用方自行写入裸标志的行为继续可见于旧 API。这类写入不进入新等待 API 的通知合同。参考 handler 使用 `CancellationMode::Cooperative`，此 API 在其他取消模式下不发布信号，等待可一直 pending。保留现有 `ExternalHook` 和 `Unsupported` 行为。

feature 开启时，按 attempt 共享一个 crate 内部的取消状态，包含原 `Arc<AtomicBool>` 和初值为 false 的 Tokio `watch::Sender<bool>`。服务通过同一个方法先设置 flag，再用 `send_replace(true)` 发布单调信号；即使当时没有订阅者，也保留 true。等待方订阅后先读当前值，再等待变化，期间保有状态的所有权。取消登记和持久化回读沿用原顺序。回读仅在 summary 的 attempt 与本次相同、注册模式为 Cooperative 且 `cancel_requested` 为 true 时发布新 API 信号；原 flag 的回读行为保留。实时发布按 `(TaskId, attempt)` 寻址，重复取消可重复发布同一个 true。登记从插入到退出使用作用域 guard，覆盖回读失败和 unwind；有 feature 和无 feature 的登记值可通过同一个内部类型适配，默认构建不分配 watch。锁内只修改内存状态，任何 store I/O 和异步等待均在锁外。

## 5. 参考 handler 的执行协议

**D3** manager 由应用创建并共享，根 operation 每次 handler 执行只提交一次。根体运行在 portable executor 上，负责组装 operation 和消费子结果，使用显式捕获的 Tokio `Handle` 启动外部作业。子操作通过 `scope.manager().as_async()` 提交，使用 `try_submit_external` 和 `ChildRequirement::Required`。根接受后保留 handle，直到结算。根提交失败没有启动任何作业，返回不可重试的 `operation_admission`；子接纳失败由根体返回同类别错误并等待根自己的结算。给示例 manager 留出同时容纳根、子和清理的容量，使用有界 `try_submit`，父体不等待同一容量池释放接纳席位。

**D4** 外部适配器的最小协议如下。回调必须立即返回，且 `Pending` 分别登记 waker。各事实可独立到达。

| 阶段 | 责任 |
| --- | --- |
| bind | 原子认领一次并登记 OperationId；二次认领返回 AlreadyBound。 |
| activate | 以显式 Tokio handle 启动作业，使用非阻塞停止通道。已在激活前收到的停止不能丢失。 |
| abandon | 释放未启动一侧的输入所有权，且不启动作业；释放事实只能在所有权确实归还后发布。 |
| 停止与结果 | 停止通道只表达请求。作业可以先发布唯一 typed outcome；summary 与其 identity 和 kind 一致。 |
| 释放与结算 | 作业实际放弃输入后发布 `ChildRelease`；领域结算在领域清理结束后发布。根 scope 管理自己的临时资源。适配器持有该资源的 `ResourceRef` 到最后一次输入使用结束，清理还受独立门闩控制。 |

在根提交前已经收到协作取消时，handler 可直接返回 `Cancelled`。提交后，在 Tokio 侧竞争等待取消和结果；取消分支只调用 `request_stop(UserCancelled)` 一次，继续等待结果与结算。若同时观察到结果和刚登记的取消，保留已经发布的结果。父业务结果就绪后只等待结算。当前 `request_stop` 对已结束的父执行会返回 `AlreadyFinished`，即使子释放仍 pending。首期通过 provider 停止前置流程来验证传播；结果发布后收到的取消仍按原服务规则记录意图并抑制重试。drop 未完成的 handle 有停止副作用，参考 handler 保留其所有权并消费子结果。

**D5** handler 仅在结束等待后返回结果。根体及子结果用拥有所有权的数据，避免跨结算保留 `ResourceRef`。先消费 outcome，再等待 settlement；审查本层、外部结算和全部子报告，任何层 `children_truncated` 都使整树证据不完整。首期参考作业在可控的正常、取消及业务失败路径都能提供完整释放证据，保留上限覆盖示例的单子节点。若观察结果出错，仍持有 handle 等待结算。报告不完整、`Transferred` 或 `RecoveryRequired` 时，示例保留 attempt 与 handle，报告一次有界诊断并保持等待，不发布终态、不触发重试、不主动释放配额。首期仅用于能确认释放的流程；这条保守分支可能使关停持续等待，采用真实 provider 前须补齐恢复与持续观察机制。无法确认释放时也不允许用超时伪造事实。

| 已确认释放后的父结果 | handler 返回 |
| --- | --- |
| Succeeded(output) | `TaskRunOutcome::Succeeded(output)` |
| Failed(error) | 传递 `TaskRunError`，只有明确无副作用或具备幂等性的业务错误可声明可重试 |
| Stopped 且原因是经本地桥接的 UserCancelled | `TaskRunOutcome::Cancelled` |
| ChildFailed 且唯一子结果为 Stopped，父快照记录本地桥接的 UserCancelled，适配器确认是该次父停止触发的作业停止 | `TaskRunOutcome::Cancelled` |
| 其他 Stopped / ChildFailed / Panicked / ExecutionFailed / 结果观察错误 | 分别返回不可重试的 `operation_stopped` / `operation_child_failed` / `operation_panicked` / `operation_execution` / `operation_observation` |

operation 会优先解析必需子失败，其次解析停止；因此保留父最终分类。真正发生在 operation 之外的 handler panic 继续由 rs-task 处理。测试可重试路径时，由根体在子成功后明确返回可重试业务错误，确保测试覆盖旧 attempt 结算与服务重试之间的边界。

## 6. 运行条件与验收

**D6** 现有服务的 drain 语义继续生效。应用先等待 task service 关停，再关闭 operation manager；不能通过 manager 关停隐式取消正常的在途 attempt。若 provider 不再报告释放，服务可能持续等待；首期允许观察等待超时并诊断，保持原观察者或执行所有者。跨进程时，当前服务可能重新排队旧 Running attempt，生产接入前需持久化 provider 作业 ID 或幂等键，并对账旧作业；本地 operation 报告随进程结束消失。

**D7** 用显式门闩分别控制作业接纳、结果发布、输入归还和根清理完成。取消路径须观察到 stop 已达外部作业、早期结果已就绪，而原 task 仍 Running、同一资源上的后续任务无法进入、关停仍等待。归还输入后仅打开领域释放门，确认根清理仍阻止完成；打开清理门后观察最终状态、资源归还与关停。可重试路径确认清理前 attempt 计数不变，清理后按原有策略推进。还需验证提交失败无作业启动、迟订阅可见取消、并发多个等待者、等待 future 被丢弃后可重新等待、旧模式及不同 attempt 互不干扰。

**D8** 在首次发布前验证默认、`operation` 和全 feature 构建，运行现有取消、重试与 SQLite 覆盖，并以参考示例中受控的外部工作验收。报告清楚区分受控作业与生产 provider，以及已运行和未运行的平台。停用试点可把业务 handler 切回原本自行等待的实现；已接纳 attempt 应按原约定排空，随后再关闭 feature。
