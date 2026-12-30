# async-resource-scope

**异步资源管理 · v0.1.0**　｜　Node.js 24+　｜　TypeScript ESM　｜　零运行时依赖　｜　MIT

当连接还没建好、读取还没结束，两个入口同时要求退出时，`ResourceScope` 负责等候已登记的工作，并按顺序清理资源。所有关闭调用共享同一个 Promise。某项清理失败时，其余清理继续执行，最终报告保留资源路径和原始错误。

## 从源码运行

在本仓根目录使用 Node.js 24 和 npm。TypeScript 与 Node.js 类型定义仅用于开发。运行时只使用 Node.js 内置功能，安装本包无需额外安装类型包。

```sh
npm ci
npm test
node examples/temporary-file.mjs
node examples/connection.mjs
npm run test:pack
```

`npm test` 执行严格编译、公开类型检查、时序回归和压力测试。`npm run test:pack` 生成临时安装包，在仓库外创建空项目，离线安装，验证依赖树、两个示例和使用方类型检查，退出时移除临时项目。

[大文件取消测试](test/file-reader.test.mjs)在 16、64、256 MiB 的稀疏文件末端发起 64 KiB 读取。读取尚未结算时两次关闭作用域，验证中断先发出、使用者完成后才关闭句柄且只关闭一次。该测试只核对生命周期，吞吐与资源占用另由使用方测量。

要保留安装包，在本仓执行 `npm pack`。将生成的文件复制到另一个 ESM 项目的根目录，再在该项目执行下列命令。这个过程无需从 npm 注册表下载本组件。

```sh
npm install ./kongbu0621-async-resource-scope-0.1.0.tgz
```

## 一个正在读取的连接

```js
import { ResourceScope } from '@kongbu0621/async-resource-scope'

const scope = new ResourceScope()
const stop = new AbortController()
const connection = scope.own('connection', { open: true }, c => { c.open = false })
scope.defer('interrupt', () => stop.abort())
scope.task('reader', async () => {
  await new Promise(resolve => stop.signal.addEventListener('abort', resolve, { once: true }))
  if (!connection.open) throw Error('连接过早关闭')
})

const closing = scope.close()
console.log(closing === scope.close()) // true
const failures = await closing
console.log(connection.open, failures.length) // false 0
```

## 关闭顺序

| 默认阶段 | 方法 | 责任 |
|---|---|---|
| 0 | `defer` | 停止生产者或发出中断 |
| 100 | `task` | 等待使用者的整个异步操作结束 |
| 200 | `own`、`acquire`、`child` | 销毁资源或关闭下属作用域 |

阶段从小到大，同阶段先登记先处理。任务在登记时立即启动。用 `defer` 登记销毁动作时，显式选用晚于所有使用者的阶段。父任务需要的中断应在父域等待前发出。详见[模拟连接](examples/connection.mjs)和[临时文件](examples/temporary-file.mjs)。

深层同步嵌套时，组件会在同一轮执行中分批启动回调，避免耗尽调用栈。关闭立即停止本域接收新资源。每项清理开始前，组件先启动本域和已挂接子树中排队的任务、工厂及提前释放回调。主动调用中断句柄的 `release()` 时，也会让先前已接纳的回调先启动。请在首次异步等待前装好监听器，并处理信号已经发出的情况。

工厂在关闭后才返回时，获取承诺拒绝交付，关闭流程仍负责释放。应在任务外等待 `close()` 并检查报告。组件不能强制停止无响应的外部操作，也无法推断任意异步函数内部隐藏的等待关系。取消方式、业务结果与重试由调用者决定。

## 文档

- [API 与迁移注意事项](docs/API.md)
- [需求](https://github.com/kongbu0621/async-resource-scope/blob/main/docs/REQUIREMENTS.md)
- [架构](https://github.com/kongbu0621/async-resource-scope/blob/main/docs/ARCHITECTURE.md)
- [实施与验收](https://github.com/kongbu0621/async-resource-scope/blob/main/docs/IMPLEMENTATION.md)

实现与回归测试参考固定版本的 [ResourceScope](https://github.com/kongbu0621/web-collector-core/blob/5e08dbb752311439cd537a6bb76b6f15b85e36a1/src/core/resource-scope.ts)，保留 [MIT 许可及版权声明](LICENSE)。旧调用者升级前须检查阶段、获取拒绝时机及子域归属。
