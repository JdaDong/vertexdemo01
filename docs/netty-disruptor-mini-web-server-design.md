# `NettyDisruptorMiniWebServer` 设计稿

这份设计稿的目标不是直接替代当前项目中的 `NettyMiniWebServer`，而是说明：**如果要在现有项目里继续往高性能事件分发方向演进，`Netty + Disruptor` 应该怎样组合，分别放在哪一层，承担什么职责。**

## 一句话定位

- **`Netty`**：负责网络接入、连接生命周期、HTTP 编解码
- **`Disruptor`**：负责进程内高性能事件分发、限流缓冲、处理流水线
- **`Router` / `MiniHandler`**：负责路由匹配和同步业务执行

所以 `NettyDisruptorMiniWebServer` 的准确定位是：

**一个以 `Netty` 为网络底座、以 `Disruptor` 为请求事件总线的迷你 Web 容器。**

## 它为什么值得加在当前项目里

当前项目已经有几条很清晰的演进线：

- `MiniWebServer` / `BioMiniWebServer`：理解阻塞式容器
- `NioMiniWebServer` / `AioMiniWebServer`：理解 Java 原生 IO 模型
- `NettyMiniWebServer`：理解成熟网络框架怎样作为容器底座
- `HighConcurrencyMiniWebServer` / `AsyncMiniWebServer`：理解 Vert.x 的高并发与异步模型
- `RxMiniWebServer`：理解响应式业务处理链

如果再加一版 `NettyDisruptorMiniWebServer`，它最适合承担的教学位置是：

- 帮助理解 **“网络事件循环”** 和 **“业务事件流水线”** 的拆分
- 帮助理解为什么高吞吐系统经常会引入 **有界 RingBuffer**
- 帮助理解 **请求过载保护**、**线程解耦**、**多阶段处理链** 这些概念怎样进入容器设计

## 分层设计

可以把 `NettyDisruptorMiniWebServer` 拆成 5 层：

### 第 1 层：网络接入层

由 `Netty` 负责：

- `ServerBootstrap`
- `EventLoopGroup`
- `Channel`
- `HttpServerCodec`
- `HttpObjectAggregator`

职责：

- 监听端口
- 接收连接
- 解码 HTTP 请求
- 维持连接生命周期

### 第 2 层：请求适配层

把 Netty 的 `FullHttpRequest` 转成项目内部统一的 `HttpRequest`。

建议复用你现有项目里的这些抽象：

- `HttpRequest`
- `HttpResponse`
- `HttpMethod`
- `PathPatternMatcher`
- `Router`

这样做的好处是：

- `NettyMiniWebServer`、`HighConcurrencyMiniWebServer`、未来的 `NettyDisruptorMiniWebServer` 可以共用同一套路由模型
- 更方便做横向教学对比

### 第 3 层：事件发布层

这里是 `Disruptor` 进入的地方。

收到 `HttpRequest` 后，不直接在线程里执行业务，而是发布成一个 `DisruptorRequestEvent`：

- 保存 `ChannelHandlerContext`
- 保存项目内 `HttpRequest`
- 保存请求开始时间
- 保存请求序号 / traceId
- 保存后续的 `HttpResponse` 或异常

职责：

- 把 Netty 接入线程和业务执行线程解耦
- 给请求提供固定容量的缓冲区
- 为后续多阶段流水线提供统一事件模型

### 第 4 层：业务处理流水线

这是 `Disruptor` 最有价值的一层。

建议拆成可串联的几个阶段：

1. **Admission 阶段**
   - 做基础校验与准入控制
   - RingBuffer 满时在发布前快速返回 `503`

2. **Route 阶段**
   - 使用现有 `Router` 做 `method + path` 匹配
   - 找到对应的 `MiniHandler`

3. **Business 阶段**
   - 执行真正业务逻辑
   - 由 `WorkHandler` worker pool 并行产出项目内 `HttpResponse`

4. **After 阶段**
   - 记录耗时、状态码、异常信息
   - 给响应补 `X-Disruptor-*` 观测头
   - 把阶段耗时、状态码分布、拒绝数等数据沉淀到 `GET /metrics`

### 第 5 层：响应回写层

`Disruptor` 不直接负责网络写回，最终仍要回到 `Netty` 的 `EventLoop`：

- 把项目内 `HttpResponse` 编码成 Netty `FullHttpResponse`
- 在对应 `Channel` 的 `eventLoop()` 上回写
- 根据 `Connection: keep-alive` 或错误情况决定是否关闭连接

## 推荐的核心类设计

下面这套类名最适合放进当前项目，既清晰，又和现有命名风格一致。

### `NettyDisruptorMiniWebServer`

主入口类，职责：

- 启动 / 停止 Netty
- 启动 / 停止 `Disruptor`
- 暴露 `router()`
- 管理 RingBuffer 大小、工作线程数、拒绝策略

建议字段：

- `int port`
- `Router router`
- `Disruptor<DisruptorRequestEvent> disruptor`
- `RingBuffer<DisruptorRequestEvent> ringBuffer`
- `EventLoopGroup bossGroup`
- `EventLoopGroup workerGroup`
- `ExecutorService disruptorExecutor`

### `DisruptorRequestEvent`

事件对象，职责：承载一次请求在流水线中的全部状态。

建议字段：

- `long sequenceId`
- `ChannelHandlerContext context`
- `HttpRequest request`
- `HttpResponse response`
- `Throwable error`
- `long startNanos`
- `boolean keepAlive`

### `NettyInboundToDisruptorHandler`

Netty 入站处理器，职责：

- 接收 `FullHttpRequest`
- 转成项目内 `HttpRequest`
- 尝试发布到 `RingBuffer`
- 如果队列已满，直接回 `503 Service Unavailable`

### `DisruptorRouteHandler`

职责：

- 根据 `request.method()` 和 `request.path()` 调用 `Router`
- 找到匹配处理器
- 产出 `HttpResponse`

### `DisruptorExceptionHandler`

职责：

- 统一兜底流水线异常
- 把未处理异常转成 `500 Internal Server Error`

### `NettyResponseWriter`

职责：

- 把项目内 `HttpResponse` 编码成 Netty 响应对象
- 切回 `context.channel().eventLoop()` 执行真正写回

## 请求处理流程

推荐把一次请求整理成下面这条链路：

1. `Netty` 接收 HTTP 请求
2. `HttpServerCodec` / `HttpObjectAggregator` 解码为 `FullHttpRequest`
3. `NettyInboundToDisruptorHandler` 适配成项目内 `HttpRequest`
4. 将请求发布到 `Disruptor` RingBuffer
5. `DisruptorRouteHandler` 调用 `Router` 和 `MiniHandler`
6. 成功时把结果写入 `event.response`
7. 失败时把异常写入 `event.error`
8. `NettyResponseWriter` 回到 `Netty EventLoop` 写回响应
9. 清理事件对象，复用槽位

## 为什么不是“Netty 被 Disruptor 替代”

这点非常关键。

`Disruptor` 不负责：

- 监听端口
- 建立 TCP 连接
- 解析 HTTP 协议
- 管理 `Channel Pipeline`

它只负责：

- 线程间传递事件
- 组织高性能流水线
- 降低锁竞争
- 用有界 RingBuffer 做高吞吐调度

所以关系一定是：

- **`Netty` 是底座**
- **`Disruptor` 是容器内部调度层**

## 线程模型建议

推荐线程模型如下：

- **Netty Boss 线程**：只负责 Accept
- **Netty Worker 线程**：只负责网络读写与编解码
- **Disruptor 消费线程**：负责路由、同步业务、指标采集
- **可选业务线程池**：仅在业务明显慢于 Disruptor 消费速度时才启用

这意味着：

- Netty 事件循环不要被慢业务阻塞
- Disruptor 消费线程不要承担长时间外部 IO
- 真正慢的数据库 / RPC 调用，最好继续异步化，而不是全部塞进 Disruptor 单阶段消费者里

## 过载保护设计

`NettyDisruptorMiniWebServer` 最值得体现的一点，就是 **有界缓冲 + 明确拒绝策略**。

当前实现已经落地的配置包括：

- `ringBufferSize`
- `maxInFlightRequests(...)`
- `requestTimeout(timeout, unit)`
- `backpressureCooldown(timeout, unit)`
- `circuitBreaker(failureThreshold, openMillis)`

当前默认行为：

- RingBuffer 有空位：正常发布事件
- RingBuffer 已满：直接返回 `503`，并通过 `X-Disruptor-Rejected-Reason=ring_buffer_full` 标记原因
- 在途请求数超过 `maxInFlightRequests(...)`：直接返回 `503`，并标记 `admission_limit`
- 当准入背压触发时，会临时关闭对应 `Channel` 的 `AutoRead`，在冷却窗口后恢复读取
- 连续 `5xx` 达到熔断阈值：在开放窗口内直接返回 `503`，并标记 `circuit_open`
- `asyncRouter()` 支持异步路由，异步结果完成后再回到 Netty `EventLoop` 写响应
- `requestTimeout(...)` 会对异步结果施加统一超时，超时返回 `504`，并附带 `X-Disruptor-Timeout=true`
- 返回 `StreamingHttpResponse` 时，会切换到 chunked 模式逐块输出，并附带 `X-Disruptor-Streaming=true`
- `/metrics` 会额外输出 admission 拒绝计数、熔断器状态、超时次数、背压暂停/恢复次数和剩余开放时间

后续仍可继续增强：

- `busySpin` / `blocking` 等等待策略
- 更细粒度的路由级超时和优先级
- 更丰富的流式协议支持（例如 SSE / NDJSON）

## 与当前项目已有类的关系

如果以后你要实现它，最建议复用和新增的边界如下：

### 直接复用

- `Router`
- `MiniHandler`
- `HttpRequest`
- `HttpResponse`
- `HttpMethod`
- `PathPatternMatcher`

### 新增

- `NettyDisruptorMiniWebServer`
- `NettyDisruptorContainerMain`
- `DisruptorRequestEvent`
- `NettyInboundToDisruptorHandler`
- `DisruptorRouteHandler`
- `NettyResponseWriter`

### 暂时不要复用

- `MiniHttpSupport`
- `RequestBytesAccumulator`

因为这两个更适合 BIO / NIO / AIO 这条“原始字节拼装”路线，而 `Netty` 已经替你完成了 HTTP 编解码。

## 一个更适合当前项目的最小可行版本

如果你不想一次把设计做太复杂，建议第一版只做下面这些能力：

1. `Netty` 收 HTTP 请求
2. 发布到单条 `Disruptor` 流水线
3. 流水线里直接调用同步 `Router`
4. 响应统一回写
5. RingBuffer 满时直接 `503`

这样它的教学定位最清晰：

- 比 `NettyMiniWebServer` 多一层 **事件总线/请求调度层**
- 但还没有复杂到变成“另一个大型框架”

## 第二版可扩展能力

当前第二版已经补上：

- Admission 并发限流
- 基于连续 `5xx` 的简易熔断器
- 优雅停机与请求排空
- 路径级 `Filter` / `Interceptor`
- 指标采集与拒绝原因暴露

如果后续继续演进，可以再加：

- 请求优先级队列
- 更细粒度的慢请求告警与自动恢复策略
- `RxRouter` 或 `AsyncRouter` 版本
- 流式响应 / 分块响应

## `Netty vs Disruptor vs Vert.x` 对比表

| 对比项 | `Netty` | `Disruptor` | `Vert.x` |
|---|---|---|---|
| **本质定位** | 高性能网络框架 | 高性能事件分发框架 | 异步事件驱动应用框架 |
| **能否单独当 Web 容器** | **可以作为容器底座** | **不能** | **可以作为高并发 Web 运行时** |
| **最擅长的层** | 网络接入层、协议处理层 | 容器内部调度层、流水线层 | 网络接入层 + 异步应用运行层 |
| **是否负责监听端口** | 是 | 否 | 是 |
| **是否负责 HTTP 编解码** | 是 | 否 | 是 |
| **是否负责事件流水线** | 有 `Pipeline`，偏网络处理 | 非常擅长，偏进程内事件处理 | 有事件循环和异步回调模型 |
| **线程模型特点** | `EventLoop` 非阻塞模型 | 多消费者 / RingBuffer 模型 | 事件循环 + worker 模型 |
| **作为容器时的典型写法** | `Netty + Router` | `Netty + Disruptor + Router` | `Vert.x + Router/Handler` |
| **适合当前项目扮演的角色** | `NettyMiniWebServer` 底层引擎 | `NettyDisruptorMiniWebServer` 的调度核心 | `HighConcurrencyMiniWebServer` / `AsyncMiniWebServer` 底层引擎 |
| **优势** | 灵活、性能高、协议能力强 | 吞吐高、锁竞争低、适合削峰和分阶段处理 | 开发效率高、异步模型完整、Web 能力更现成 |
| **短板** | 需要自己封装容器抽象 | 不处理网络与协议，不能单独成容器 | 抽象更高，自定义底层细节不如 Netty 直接 |
| **一句话理解** | **造容器的底层发动机** | **容器内部的高性能传送带** | **更高层的高并发 Web 运行时** |

## 最后一句话总结

如果你问：**“`NettyDisruptorMiniWebServer` 该怎么设计？”**

最稳的答案就是：

**让 `Netty` 负责接收 HTTP 请求和管理连接，让 `Disruptor` 负责把请求作为事件在容器内部高吞吐分发，再复用当前项目已有的 `Router` / `HttpRequest` / `HttpResponse` 进行业务处理与响应回写。**
