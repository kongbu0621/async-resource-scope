# ResourceScope API · v0.1.0

从包根引入。运行环境为 Node.js 24 及以上版本，模块格式为 ESM。所有类型从同一入口导出。

```ts
import { ResourceScope } from '@kongbu0621/async-resource-scope'
import type { CleanupFailure, CleanupReport, ResourceHandle } from '@kongbu0621/async-resource-scope'
```

每个实例管理一组有序条目。资源名称用于诊断，允许重名。名称须为字符串，阶段须为有限数值，允许负数和小数。阶段越小越早处理，同阶段按登记顺序处理。参数或状态不合法时同步抛错，工厂或任务不会启动。

| 调用 | 返回 | 默认阶段 | 生效时机 |
|---|---|---|---|
| `new ResourceScope()` | 独立开放域 | — | 创建时 |
| `defer(name, action, phase?)` | `ResourceHandle` | 0 | 关闭时调用，可提前释放或移交 |
| `own(name, value, release, phase?)` | 原值 `T` | 200 | 关闭时调用 `release(value)` |
| `acquire(name, factory, release, phase?)` | `Promise<T>` | 200 | 先保留位置，随即调用工厂 |
| `task(name, action, phase?)` | `void` | 100 | 立即启动，阶段控制关闭时等待的顺序 |
| `child(name, child, phase?)` | 传入的子域 | 200 | 父域处理到此处时开始或等候子域关闭 |
| `close()` | `Promise<CleanupReport>` | — | 第一次调用立即开始，后续调用共享同一 Promise |

## 登记、释放与接管

`action` 返回 `void` 或 `PromiseLike<void>`。释放器接收资源值，返回类型相同。普通资源的所有权以登记条目为单位。一个对象登记两次会产生两个释放责任，调用者须保证同一份资源只有一个所有者。

- `handle.release()` 返回同一个 `Promise<void>`。开放时立即发起释放，关闭期间只等原位置。无论释放成功或抛错，完成承诺都兑现。最终错误从 `close()` 读取。
- `handle.disown()` 仅在开放、该条目尚未开始释放时可调用一次。调用者从此负责资源。原句柄的 `release()` 只返回已完成的承诺。再次移交、开始释放后移交或关闭时移交都会同步抛错。
- 在使用结束前不要主动释放。若 `defer` 登记的是销毁动作，请显式传入晚于使用者的阶段。

普通同步清理保持原顺序。非常深的回调链里，嵌套调用的 `release()` 和 `close()` 会先占有执行权，实际回调可能在调用栈回退后、同一轮同步执行中启动。要判断完成，请等待返回的 Promise。一个句柄完成只能说明该条目处理完毕，不能说明其他作用域已关闭。

```js
const first = new ResourceScope()
const second = new ResourceScope()
const handle = first.defer('file', dispose, 200)
handle.disown()
try {
  second.defer('file', dispose, 200)
} catch (error) {
  await dispose() // 新持有方拒绝登记，由接管方清理
  throw error
}
```

## 获取、取消与任务

`factory` 返回 `PromiseLike<T>`。同步抛错或异步拒绝时，获取承诺以原错误拒绝，不调用释放器。工厂创建成功且此时仍开放才能交付。先开始关闭时，迟到值进入清理流程，获取承诺以关闭错误拒绝。拒绝不等实际释放完成。已拒绝的获取由库立即观察，调用方仍需处理该结果。

`task` 在调用回调前登记，观察同步异常和返回承诺的拒绝。若任务把未处理的获取错误继续抛出，该错误会作为任务失败报告。若调用者需要单独处理预期的取消，应在任务内部捕获并分类。

将从获取到最后一次使用的全过程放在已登记任务内。默认等待任务的阶段为 100，资源为 200。同阶段仅在使用者先登记时安全。直接在任务外获取时，由调用者保证使用期间不会并发关闭。关闭开始后只允许追加尚未越过的任务。此类回调只能完成已有工作，不应开始新的资源使用。

宿主用 `close()` 发起关闭，可用阶段 0 的回调向生产者发出 `AbortController.abort()` 等中断信号。工作是否重试、如何响应信号由调用方决定。外部工厂、任务或释放器不返回时，关闭也可能一直等待。

## 子域与等待关系

父域可以挂接多个子域。每个子域必须处于开放状态且没有父域。自环、祖先回挂、重复挂接、多个父域、挂接正在关闭或已关闭的子域均会失败，原归属不变。子域的阶段在本域内排序。若父任务依赖子域持有的资源，把可独立发出的中断放到父域等待之前。不要在父任务使用期间自行关闭子域。

中间域还开放时，它的祖先可能已经开始关闭。若待挂接的子树正在等这个祖先关闭，或等待排在中间域之后的祖先条目，挂接可能形成等待环。对可识别的环，`child()` 在修改归属前同步抛出 `Circular resource wait.`，原持有方仍负责该子树。等待排在中间域之前的释放仍然合法。

禁止在回调内等待所属域、祖先域的关闭，或等待依赖当前回调结束的释放。对直接返回的、由同一模块实例产生的 `close()` 和 `release()` 承诺，组件检查可见的循环等待。若一个或多个 `acquire()` 工厂直接返回这些承诺，交付只依赖末端工厂的结果，不等资源释放。检测到闭环时报告 `Circular resource wait.`，继续其他清理。工厂的错误仍由获取承诺返回。

`async` 包装、`.then()`、`Promise.all()`、外部事件、其他模块副本及未登记的异步工作可能隐藏真实依赖。组件无法推断这些等待关系。同步回调若只想触发关闭，可以用 `() => { void scope.close() }`，在域外等待共享结果。

## 关闭报告

```ts
interface CleanupFailure {
  readonly resource: string
  readonly error: unknown
}
type CleanupReport = readonly CleanupFailure[]
```

报告按关闭顺序排列，包含任务和释放错误。子域错误在子域对应的位置展开，名称前加父条目名和斜杠。报告数组及各条记录冻结。原始错误按引用保留，既不改写也不冻结。不要把可能含私有信息的错误直接写入公开日志。空报告表示没有记录到清理或任务错误，业务结果由调用者判定。
