# async-resource-scope · 实施方案

**异步资源的确定性关闭**　｜　v0.1 设计草案，待实现和验证

1. 固定[原实现](https://github.com/kongbu0621/web-collector-core/blob/5e08dbb752311439cd537a6bb76b6f15b85e36a1/src/core/resource-scope.ts)与[测试来源](https://github.com/kongbu0621/web-collector-core/blob/5e08dbb752311439cd537a6bb76b6f15b85e36a1/tests/resource-scope.test.mjs)。若迁移源码，保留原 MIT 版权及许可文本。不得连带引入采集器错误和结果判定。
2. 先用可控 Promise 逐步放行，覆盖同步抛错、关闭期间回调、提前 release 后 close、移交、并发重入、迟到资源及子域错误。用事件顺序断言，避免仅凭延时猜测。
3. 从打包产物运行两个独立例子，分别验证临时文件与虚构连接。用依赖树确认零业务依赖。关闭顺序、错误聚合和共享 Promise 身份均属兼容合同。
4. 原消费者在单独的升级中切换。若关闭顺序回归，回到原版本并补最小复现。禁止两个实现同时拥有同一个资源。

## 迁移前必须覆盖的反例

固定来源的 `acquire` 在关闭中等待自身条目的 `completed`。任务先登记，阶段设为 100。任务内发起一次延迟获取，分别使用阶段 0、100、150。先关闭，再让工厂成功。原实现只有阶段 0 能顺利完成，后两种顺序在任务和释放条目之间形成等待环。

```js
const gate = Promise.withResolvers()
const events = []
const s = new ResourceScope()
s.task('reader', async () => {
  try {
    await s.acquire('file', () => gate.promise, () => events.push('release'), phase)
    events.push('delivered')
  } catch {
    events.push('rejected')
  }
}, 100)
const closed = s.close()
gate.resolve('fixture')
await closed
```

- 每组在隔离进程运行。超时或进程退出但未到达末尾均为失败。必须出现一次拒绝、一次释放、零次交付。阶段 100 和 150 必须先结束任务再释放，不能通过改释放顺序消除等待环。
- 释放函数改为抛错时，关闭仍完成并只报告该资源一次。另测工厂拒绝、同步抛错、关闭前已交付和提前释放。
- 校验 A → B → A、A → A、同一子域重复接入、两父争用。失败后原树仍能完整关闭。阶段 20 中插入 10、20、30，只有后两个回调可执行。
- 这些是新组件的验收条件。来源仓已有的关闭时序断言需要逐条复核，不能直接认作新合同通过。

## 另一种顺序也要测试

先登记阶段 100 的任务，在任务中等待工厂成功，然后读一次、让出一个微任务、再读一次，最后才结束任务。释放函数将对象标记为已关闭。让工厂先成功，经过 0 至 5 次 `await Promise.resolve()` 后再触发 `close()`，分别使用阶段 0、100、200。

- 阶段 0 只作旧顺序的反例。隔离副本在部分交错中先释放后使用。阶段 100 的测试中任务先登记，阶段 200 额外验证严格先后。
- 对安全顺序，每个交错只能拒绝交付或完整读完再释放。任何一次读到已关闭对象、重复释放、任务被遗弃或关闭未完成均为失败。
- 增加“资源先登记、多个任务共享、关闭中调用提前释放”的组合。一个任务结束后，另一个未结束前不得销毁资源。
