# async-resource-scope · 实施方案

**异步资源的确定性关闭**　｜　v0.1 设计草案，待实现和验证

1. 固定[原实现](https://github.com/kongbu0621/web-collector-core/blob/5e08dbb752311439cd537a6bb76b6f15b85e36a1/src/core/resource-scope.ts)与[测试来源](https://github.com/kongbu0621/web-collector-core/blob/5e08dbb752311439cd537a6bb76b6f15b85e36a1/tests/resource-scope.test.mjs)。若迁移源码，保留原 MIT 版权及许可文本。不得连带引入采集器错误和结果判定。
2. 先用可控 Promise 逐步放行，覆盖同步抛错、关闭期间回调、提前 release 后 close、移交、并发重入、迟到资源及子域错误。用事件顺序断言，避免仅凭延时猜测。
3. 从打包产物运行两个独立例子，分别验证临时文件与虚构连接。用依赖树确认零业务依赖。关闭顺序、错误聚合和共享 Promise 身份均属兼容合同。
4. 原消费者在单独的升级中切换。若关闭顺序回归，回到原版本并补最小复现。禁止两个实现同时拥有同一个资源。
