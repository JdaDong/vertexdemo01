# 最小 Web 容器与迷你 Servlet 容器设计说明

这个目录中的实现主要用于**学习 Web 容器原理**，目标不是替代 Tomcat，而是让你逐步看清：

1. HTTP 容器最小骨架是什么
2. BIO、NIO、AIO、Netty、RxJava、阻塞、高并发、异步等请求处理模型有什么区别
3. `HttpServlet`、`Filter`、`Cookie`、`Session` 是怎样继续叠加到容器上的

## 现在包含三层能力

### 第一层：多种迷你 HTTP 容器

基础组件在 `miniweb` 包下：

- `MiniWebServer`：监听端口、接收连接、解析 HTTP 请求，代表最原始的阻塞式容器
- `BioMiniWebServer`：显式 Java BIO 版本，使用 `ServerSocket` / `Socket`
- `NioMiniWebServer`：显式 Java NIO 版本，使用 `Selector` / `SocketChannel`
- `AioMiniWebServer`：显式 Java AIO 版本，使用异步 Channel 与 CompletionHandler
- `NettyMiniWebServer`：基于 Netty 的 HTTP 容器版本，使用 Channel Pipeline 与事件循环
- `HighConcurrencyMiniWebServer`：用 Vert.x 处理连接与请求，再复用同步 `Router`
- `AsyncMiniWebServer`：用 Vert.x 处理连接与请求，路由处理结果直接返回 `CompletionStage<HttpResponse>`
- `RxMiniWebServer`：基于 Netty + RxJava `Single` 的响应式容器版本
- `Router`：同步处理器路由器
- `AsyncRouter`：异步处理器路由器
- `RxRouter`：响应式处理器路由器
- `MiniHandler`：同步业务处理函数接口
- `AsyncMiniHandler`：异步业务处理函数接口
- `RxMiniHandler`：响应式业务处理函数接口
- `PathPatternMatcher`：统一处理精确匹配与 `/prefix/*` 前缀匹配
- `HttpRequest` / `HttpResponse`：协议对象
- `MiniHttpSupport` / `RequestBytesAccumulator`：BIO、NIO、AIO 三种容器共用的 HTTP 请求拼装与解析工具

这层已经具备一个 Web 容器最核心的能力：

- 接收 HTTP 请求
- 管理 Socket / 连接生命周期
- 调用应用代码
- 生成 HTTP 响应

### 第二层：迷你 Servlet 容器

Servlet 相关组件在 `miniweb.servlet` 包下：

- `MiniServletContainer`：注册 `HttpServlet`、`Filter` 并驱动生命周期
- `SimpleServletConfig`：给 Servlet 提供配置对象
- `SimpleFilterConfig`：给 Filter 提供配置对象
- `ServletContextAdapter`：提供最小 `ServletContext`
- `ServletRequestAdapter`：把 `HttpRequest` 适配为 `HttpServletRequest`
- `ServletResponseAdapter`：把 `HttpServletResponse` 输出回写到底层 `HttpResponse`

### 第三层：会话与拦截增强

为了让容器更接近真实 Servlet 容器，又补了两组关键能力：

- `HelloFilter`：示例过滤器
- `CookieSupport`：Cookie 解析和 `Set-Cookie` 生成
- `MiniSessionManager`：会话创建、查找、销毁和 Session ID 轮换
- `MiniHttpSession`：`HttpSession` 的最小实现

## 九种 HTTP 容器的处理模型

### `MiniWebServer`

- 连接来源：`ServerSocket`
- IO 模型：阻塞式
- 业务模型：同步 `MiniHandler`
- 定位：帮助理解容器是如何最原始地接收和解析 HTTP 请求的

### `BioMiniWebServer`

- 连接来源：`ServerSocket` / `Socket`
- IO 模型：阻塞式 BIO
- 业务模型：同步 `MiniHandler`
- 执行方式：接收线程负责接入，连接处理交给工作线程池
- 定位：帮助把“阻塞式容器”明确映射到 Java BIO 概念上

### `NioMiniWebServer`

- 连接来源：`ServerSocketChannel`
- IO 模型：非阻塞 NIO
- 业务模型：同步 `MiniHandler`
- 执行方式：`Selector` 负责 Accept / Read / Write 事件，同步业务转交工作线程池
- 定位：帮助理解 Java 原生非阻塞 IO 如何落到 Web 容器上

### `AioMiniWebServer`

- 连接来源：`AsynchronousServerSocketChannel`
- IO 模型：异步 AIO
- 业务模型：同步 `MiniHandler`
- 执行方式：接入、读、写都由 CompletionHandler 回调推进，同步业务转交工作线程池
- 定位：帮助理解 Java 原生异步 Channel 模型怎样组织连接生命周期

### `NettyMiniWebServer`

- 连接来源：Netty `ServerBootstrap`
- IO 模型：Netty 非阻塞事件驱动网络层
- 业务模型：同步 `MiniHandler`
- 执行方式：HTTP 编解码由 `Channel Pipeline` 负责，同步业务转交工作线程池
- 定位：帮助理解基于成熟网络框架构建自定义 Web 容器的思路

### `NettyDisruptorMiniWebServer`

- 连接来源：Netty `ServerBootstrap`
- IO 模型：Netty 非阻塞网络层 + Disruptor 事件分发层
- 业务模型：同步 `MiniHandler` + 异步 `AsyncMiniHandler`
- 执行方式：HTTP 编解码仍由 Netty 负责，请求进入 RingBuffer 后会依次经过 `Admission -> Route -> Business -> After -> Write` 多阶段流水线；若命中 `asyncRouter()`，则在异步结果完成后回到 Netty `EventLoop` 写回响应
- 连接行为：普通 HTTP/1.1 请求支持 `Keep-Alive`，RingBuffer 满载、Admission 超限或熔断器打开时都会快速返回 `503 Service Unavailable`；若触发准入背压，还会临时关闭 `AutoRead` 再恢复
- Admission 能力：支持 `maxInFlightRequests(...)` 配置在途请求上限，支持 `circuitBreaker(failureThreshold, openMillis)` 基于连续 `5xx` 的简易熔断
- 生命周期能力：支持 `gracefulShutdownTimeout(timeout, unit)` 配置优雅停机窗口；`stop()` 会先关闭监听、拒绝新业务请求，再尽量等待在途请求与已发布事件排空，超时后强制收尾
- 扩展能力：支持路径级 `addFilter(...)` / `addInterceptor(...)`，可以把过滤链、前置短路和完成回调挂到现有同步路由上
- 可观测性：内建 `GET /metrics` 端点，响应头会附带 `X-Disruptor-Stages`、`X-Disruptor-Sequence`、`X-Disruptor-Elapsed-Micros`、`X-Disruptor-Stage-Elapsed-Micros`，拒绝响应还会附带 `X-Disruptor-Rejected-Reason`，并输出 shutdown 状态、排空请求数与优雅停机超时配置
- 定位：帮助理解在容器内部加入高吞吐事件总线后，网络接入和业务调度怎样分层

### `HighConcurrencyMiniWebServer`

- 连接来源：Vert.x `HttpServer`
- IO 模型：非阻塞网络层
- 业务模型：同步 `MiniHandler`
- 执行方式：网络事件由事件循环处理，同步业务转交 worker 池
- 定位：帮助理解为什么高并发场景需要把网络 IO 和同步业务执行拆开

### `AsyncMiniWebServer`

- 连接来源：Vert.x `HttpServer`
- IO 模型：非阻塞网络层
- 业务模型：异步 `AsyncMiniHandler`
- 执行方式：业务逻辑直接返回 `CompletionStage<HttpResponse>`，容器在 Future 完成后再回响应
- 定位：帮助理解数据库、RPC、远程 HTTP 调用这类异步链路怎样进入容器模型

### `RxMiniWebServer`

- 连接来源：Netty `ServerBootstrap`
- IO 模型：Netty 非阻塞网络层
- 业务模型：响应式 `RxMiniHandler`
- 执行方式：业务逻辑返回 `Single<HttpResponse>`，容器订阅结果后再回写响应
- 定位：帮助理解用 RxJava 把异步业务链路表达成响应式流的方式

## 异步容器请求处理流程

1. `AsyncMiniWebServer` 接收 HTTP 请求
2. 解析请求头、参数和请求体，构造 `HttpRequest`
3. `AsyncRouter` 根据 `方法 + 路径模式` 找到目标 `AsyncMiniHandler`
4. `AsyncMiniHandler` 返回 `CompletionStage<HttpResponse>`
5. 容器可选地对异步结果施加统一请求超时
6. 如果返回的是普通 `HttpResponse`，则在完成后一次性写回；如果返回 `StreamingHttpResponse`，则以 chunked 方式逐块写回
7. 若在途请求数超过上限，则在接入阶段直接返回 `503`
8. 如果异步阶段失败，则统一回写 `500`；如果超时，则返回 `504`

## Servlet 请求处理流程

1. `MiniWebServer` 接收 HTTP 请求
2. 解析请求行、请求头、请求体和参数
3. `Router` 根据路径模式把请求转发到 `MiniServletContainer`
4. `MiniServletContainer` 找到匹配的 `Filter` 列表
5. `ServletRequestAdapter` / `ServletResponseAdapter` 完成协议对象适配
6. `FilterChain` 先执行过滤器，再进入目标 `HttpServlet`
7. `HttpServlet.service()` 根据方法分发到 `doGet()` / `doPost()` 等
8. 如果业务代码访问 `getSession()`，`MiniSessionManager` 会分配或恢复会话
9. 最终响应头、`Set-Cookie` 和响应体一起写回到底层 `HttpResponse`

## 目前已经支持的 Servlet 能力

- `HttpServlet` 生命周期
  - `init()`
  - `service()`
  - `destroy()`
- 路径模式匹配
  - 精确匹配：`/hello`
  - 前缀匹配：`/hello/*`
- `Filter` 链
  - 多个 Filter 按注册顺序执行
  - 支持按路径模式生效
- 基础请求访问
  - `getMethod()`
  - `getRequestURI()` / `getRequestURL()`
  - `getHeader()` / `getHeaderNames()`
  - `getParameter()` / `getParameterMap()`
  - `getReader()` / `getInputStream()`
  - `getServletPath()` / `getPathInfo()`
  - `getCookies()`
- 基础响应输出
  - `setStatus()`
  - `setHeader()` / `addHeader()`
  - `addCookie()`
  - `getWriter()` / `getOutputStream()`
  - `sendError()`
  - `sendRedirect()`
- 基础 Session 管理
  - `getSession()`
  - `getSession(boolean)`
  - `getRequestedSessionId()`
  - `changeSessionId()`
  - `setAttribute()` / `getAttribute()`
  - `invalidate()`

## 与真正 Tomcat 的差距

当前实现已经从“能跑 Servlet”推进到“带基础 Filter / Session 的 Servlet 容器雏形”，但距离生产级容器还有明显差距：

- 没有 Listener
- 没有异步 Servlet 支持
- 没有注解扫描和自动装配
- 没有类加载隔离
- 没有 WAR 部署能力
- 没有完整规范兼容性
- 没有静态资源与欢迎页
- Session 失效与 Cookie 策略仍较简化

## 推荐后续演进顺序

如果你想继续把它做得更像 Tomcat，建议按这个顺序演进：

1. 加 `Listener` 与容器事件
2. 完善静态资源与默认首页
3. 补 `Filter` / `Servlet` 初始化参数配置
4. 增强 Session 过期清理与 Cookie 属性控制
5. 支持注解扫描与自动注册
6. 在 Servlet 容器里补真正的异步 Servlet 语义
7. 再考虑更完整的 Servlet 规范兼容
