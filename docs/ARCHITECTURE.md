# async-resource-scope · 架构

**异步资源的确定性关闭**　｜　v0.1 设计草案，待实现和验证

TypeScript ESM 包。一个 Scope 拥有有序条目和共享关闭 Promise。状态从 OPEN 进入 CLOSING，再进入 CLOSED。先公开关闭 Promise 再触发任何回调，以承受同步重入。按较小 phase 优先、同阶段按登记顺序处理。任务的生产者先停，再等待任务，最后释放依赖。

| 方法 | 合同 |
|---|---|
| `defer(name, action, phase)` | 返回句柄。`release()` 可重复等待，`disown()` 仅限开放且释放未开始，由调用方明确接管 |
| `own / child` | 登记已有对象或嵌套域。子错误带资源路径。禁止形成环 |
| `acquire(name, factory, release, phase)` | 调 factory 前占位。底层创建和交给调用者的 Promise 分离。关闭中收到资源先按序释放，再向调用者报告获取不可用 |
| `task(name, action, phase)` | 立即观察失败，允许生产者关闭期间的迟到回调被收集。完全关闭后拒绝执行。禁止等待自己的所属域关闭 |
| `close()` | 共享一次关闭，返回只读错误报告。业务结果由上层处理 |

不承诺能强制终止永不返回的外部操作。调用方需提供可中断的生产者，并负责超时观测。
