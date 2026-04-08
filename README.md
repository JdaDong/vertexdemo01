# vertxdemo01

一个用于学习 Web 容器演进过程的 Java 示例项目，目前包含多类 HTTP/Servlet 示例：

- **Vert.x HTTP 服务**
- **纯 Java 手写最小 Web 容器**
- **显式 Java BIO 迷你 Web 容器**
- **基于 Java NIO Selector 的迷你 Web 容器**
- **基于 Java AIO Channel 的迷你 Web 容器**
- **基于 Netty 的迷你 Web 容器**
- **基于 Vert.x 的更高并发迷你 Web 容器**
- **基于 RxJava `Single` 的响应式迷你 Web 容器**
- **基于 `CompletionStage` 的异步迷你 Web 容器**
- **支持 `HttpServlet`、`Filter`、`Session` 的迷你 Servlet 容器**

## 环境要求

- JDK 17+
- Maven 3.9+

## 文档索引

- [`docs/mini-web-container.md`](docs/mini-web-container.md)：项目里各类迷你容器与迷你 Servlet 容器的整体设计说明
- [`docs/vertx-web-container-comparison.md`](docs/vertx-web-container-comparison.md)：`Vert.x` 是否可以作为 Web 容器的说明版整理
- [`docs/vertx-web-container-interview-qa.md`](docs/vertx-web-container-interview-qa.md)：`Vert.x` 与 Web 容器的面试问答版
- [`docs/netty-disruptor-mini-web-server-design.md`](docs/netty-disruptor-mini-web-server-design.md)：`NettyDisruptorMiniWebServer` 设计稿与 `Netty vs Disruptor vs Vert.x` 对比表

## 项目结构

```text
src
├── main
│   └── java/com/example/vertxdemo01
│       ├── Main.java
│       ├── MainVerticle.java
│       └── miniweb
│           ├── AioContainerMain.java
│           ├── AioMiniWebServer.java
│           ├── AsyncContainerMain.java
│           ├── AsyncMiniHandler.java
│           ├── AsyncMiniWebServer.java
│           ├── AsyncRouter.java
│           ├── BioContainerMain.java
│           ├── BioMiniWebServer.java
│           ├── HighConcurrencyContainerMain.java
│           ├── HighConcurrencyMiniWebServer.java
│           ├── HttpMethod.java
│           ├── HttpRequest.java
│           ├── HttpResponse.java
│           ├── MiniContainerMain.java
│           ├── MiniHandler.java
│           ├── MiniHttpSupport.java
│           ├── MiniWebServer.java
│           ├── NettyContainerMain.java
│           ├── NettyMiniWebServer.java
│           ├── NioContainerMain.java
│           ├── NioMiniWebServer.java
│           ├── PathPatternMatcher.java
│           ├── RequestBytesAccumulator.java
│           ├── Router.java
│           ├── RxContainerMain.java
│           ├── RxMiniHandler.java
│           ├── RxMiniWebServer.java
│           ├── RxRouter.java
│           └── servlet
│               ├── CookieSupport.java
│               ├── HelloFilter.java
│               ├── HelloServlet.java
│               ├── MiniHttpSession.java
│               ├── MiniServletContainer.java
│               ├── MiniServletContainerMain.java
│               ├── MiniSessionManager.java
│               ├── ServletAdapterSupport.java
│               ├── ServletContextAdapter.java
│               ├── ServletRequestAdapter.java
│               ├── ServletResponseAdapter.java
│               ├── SimpleFilterConfig.java
│               └── SimpleServletConfig.java
└── test
    └── java/com/example/vertxdemo01
        ├── MainVerticleTest.java
        ├── miniweb
        │   ├── AioMiniWebServerTest.java
        │   ├── AsyncMiniWebServerTest.java
        │   ├── BioMiniWebServerTest.java
        │   ├── HighConcurrencyMiniWebServerTest.java
        │   ├── MiniWebServerTest.java
        │   ├── NettyDisruptorMiniWebServerTest.java
        │   ├── NettyMiniWebServerTest.java
        │   ├── NioMiniWebServerTest.java
        │   └── RxMiniWebServerTest.java
        └── miniweb/servlet
            └── MiniServletContainerTest.java
```

## 启动 Vert.x 示例

在项目根目录执行：

```bash
mvn compile exec:java
```

启动成功后可访问：

- `http://localhost:8888/`
- `http://localhost:8888/health`

### Vert.x 自定义端口

```bash
mvn compile exec:java -Dhttp.port=8080
```

或：

```bash
HTTP_PORT=8080 mvn compile exec:java
```

## 启动最小 Web 容器

运行手写容器示例：

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.MiniContainerMain
```

默认端口为 `9090`，可访问：

- `http://localhost:9090/`
- `http://localhost:9090/health`
- `http://localhost:9090/echo`

### 最小 Web 容器特点

- `ServerSocket` + 阻塞 IO
- `Router` 支持精确匹配和 `/api/*` 这类前缀匹配
- 更适合理解“HTTP 请求是怎么被最原始地接住并分发”的

## 启动 Java BIO 迷你 Web 容器

运行显式 BIO 版本：

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.BioContainerMain
```

默认端口为 `9494`，可访问：

- `http://localhost:9494/`
- `http://localhost:9494/health`
- `http://localhost:9494/echo`

### BIO 容器自定义端口

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.BioContainerMain -Dmini.bio.port=8085
```

或：

```bash
MINI_BIO_PORT=8085 mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.BioContainerMain
```

### BIO 容器特点

- 基于 Java `ServerSocket` / `Socket`
- 每个连接在阻塞式读写模型下处理
- 适合对照 `MiniWebServer` 理解显式 BIO 命名版本的完整实现

## 启动 Java NIO 迷你 Web 容器

运行基于 `Selector` 的版本：

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.NioContainerMain
```

默认端口为 `9595`，可访问：

- `http://localhost:9595/`
- `http://localhost:9595/health`
- `http://localhost:9595/api/users/42`
- `http://localhost:9595/echo`

### NIO 容器自定义端口

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.NioContainerMain -Dmini.nio.port=8086
```

或：

```bash
MINI_NIO_PORT=8086 mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.NioContainerMain
```

### NIO 容器特点

- 基于 Java `Selector`、`ServerSocketChannel`、`SocketChannel`
- 网络 IO 使用单线程事件循环，业务处理转交线程池
- 适合观察“非阻塞网络层 + 同步 Handler”的 Java 原生实现

## 启动 Java AIO 迷你 Web 容器

运行基于异步 Channel 的版本：

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.AioContainerMain
```

默认端口为 `9696`，可访问：

- `http://localhost:9696/`
- `http://localhost:9696/health`
- `http://localhost:9696/api/users/42`
- `http://localhost:9696/echo`

### AIO 容器自定义端口

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.AioContainerMain -Dmini.aio.port=8087
```

或：

```bash
MINI_AIO_PORT=8087 mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.AioContainerMain
```

### AIO 容器特点

- 基于 Java `AsynchronousServerSocketChannel` / `AsynchronousSocketChannel`
- 连接接入和读写回调都由异步 CompletionHandler 驱动
- 适合观察 Java 原生 AIO 与同步业务路由的组合方式

## 启动 Netty 迷你 Web 容器

运行基于 Netty `Channel Pipeline` 的版本：

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.NettyContainerMain
```

默认端口为 `9797`，可访问：

- `http://localhost:9797/`
- `http://localhost:9797/health`
- `http://localhost:9797/api/users/42`
- `http://localhost:9797/echo`

### Netty 容器自定义端口

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.NettyContainerMain -Dmini.netty.port=8088
```

或：

```bash
MINI_NETTY_PORT=8088 mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.NettyContainerMain
```

### Netty 容器特点

- 基于 Netty `HttpServerCodec`、`HttpObjectAggregator`、`Channel Pipeline`
- 网络事件由 Netty `EventLoop` 处理，同步业务转交独立线程池
- 适合观察“网络框架底座 + 自定义 Router 抽象”的容器实现方式

## 启动 Netty + Disruptor 迷你 Web 容器

运行基于 Netty + Disruptor `RingBuffer` 的版本：

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.NettyDisruptorContainerMain
```

默认端口为 `9897`，可访问：

- `http://localhost:9897/`
- `http://localhost:9897/health`
- `http://localhost:9897/api/users/42`
- `http://localhost:9897/async/slow`
- `http://localhost:9897/stream`
- `http://localhost:9897/echo`

### NettyDisruptor 容器自定义端口

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.NettyDisruptorContainerMain -Dmini.netty.disruptor.port=8089
```

或：

```bash
MINI_NETTY_DISRUPTOR_PORT=8089 mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.NettyDisruptorContainerMain
```

### NettyDisruptor 容器特点

- 底层网络接入仍由 Netty `EventLoop` 与 `Channel Pipeline` 负责
- 请求先进入 Disruptor `RingBuffer`，再由工作处理器消费并执行同步 `Router` 或异步 `asyncRouter()`
- 具备 `Admission -> Route -> Business -> After -> Write` 多阶段流水线、`Keep-Alive` 与内建 `GET /metrics`
- 可通过 `requestTimeout(timeout, unit)` 对异步路由统一施加超时治理，超时返回 `504` 并附带 `X-Disruptor-Timeout=true`
- 可通过 `maxInFlightRequests(...)` 配置在途请求上限，超限时快速返回 `503`
- 可通过 `backpressureCooldown(timeout, unit)` 配置 Netty 级读压制恢复窗口，触发准入背压时会临时关闭 `AutoRead`
- 可通过 `circuitBreaker(failureThreshold, openMillis)` 打开简易熔断器，在连续 `5xx` 后短暂拒绝新请求
- 可通过 `gracefulShutdownTimeout(timeout, unit)` 配置优雅停机排空窗口，`stop()` 会先拒绝新业务请求，再等待在途请求和 RingBuffer 事件尽量排空
- 支持路径级 `addFilter(...)` / `addInterceptor(...)` 扩展，同一个路由可挂接过滤链和前后置拦截逻辑
- 支持返回 `StreamingHttpResponse`，通过 `Transfer-Encoding: chunked` 与 `X-Disruptor-Streaming=true` 逐块输出响应
- 拒绝响应会附带 `X-Disruptor-Rejected-Reason`，`/metrics` 会额外暴露 admission、circuit breaker、超时、背压暂停/恢复以及 shutdown 状态/排空请求数指标
- 适合观察“网络底座 + 事件总线调度层”的容器实现方式

## 启动高并发迷你 Web 容器

运行基于 Vert.x 非阻塞 `HttpServer` 的版本：

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.HighConcurrencyContainerMain
```

默认端口为 `9292`，可访问：

- `http://localhost:9292/`
- `http://localhost:9292/health`
- `http://localhost:9292/api/users/42`
- `http://localhost:9292/echo`

### 高并发容器自定义端口

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.HighConcurrencyContainerMain -Dmini.high.port=8083
```

或：

```bash
MINI_HIGH_PORT=8083 mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.HighConcurrencyContainerMain
```

### 高并发容器特点

- 底层用 Vert.x 处理连接与网络 IO
- 仍然复用同步 `Router` / `MiniHandler` 编程模型
- 同步业务逻辑被转交给 worker 线程池执行
- 适合对比“阻塞容器”和“高并发容器”的线程模型差异

## 启动异步迷你 Web 容器

运行真正异步语义的版本：

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.AsyncContainerMain
```

默认端口为 `9393`，可访问：

- `http://localhost:9393/`
- `http://localhost:9393/health`
- `http://localhost:9393/async/slow?delay=300`
- `http://localhost:9393/echo`

### 异步容器自定义端口

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.AsyncContainerMain -Dmini.async.port=8084
```

或：

```bash
MINI_ASYNC_PORT=8084 mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.AsyncContainerMain
```

### 异步容器特点

- 路由 API 改为 `AsyncRouter`
- 业务处理器接口改为 `AsyncMiniHandler`
- 每个 Handler 直接返回 `CompletionStage<HttpResponse>`
- 更适合演示数据库访问、RPC、远程 HTTP 调用等异步链路

### 八种迷你 Web 容器的区别

- `MiniWebServer`
  - 教学版最小实现
  - `ServerSocket` + 阻塞 IO
  - 每个连接交给线程池任务处理
- `BioMiniWebServer`
  - 显式 Java BIO 命名版本
  - 共用新的 HTTP 解析辅助层
  - 适合和 `NioMiniWebServer` / `AioMiniWebServer` 做横向对比
- `NioMiniWebServer`
  - Java NIO 非阻塞网络层
  - `Selector` 负责接入与读写事件
  - 同步业务逻辑转交线程池执行
- `AioMiniWebServer`
  - Java AIO 异步 Channel 网络层
  - 接入和读写通过 CompletionHandler 回调推进
  - 同步业务逻辑转交线程池执行
- `NettyMiniWebServer`
  - Netty `EventLoop` + `Channel Pipeline` 网络层
  - HTTP 编解码交给 Netty，业务仍复用同步 `Router`
  - 更适合理解“网络框架底座 + 自定义容器抽象”的组合
- `NettyDisruptorMiniWebServer`
  - Netty 网络层 + Disruptor 多阶段流水线
  - `Admission -> Route -> Business -> After -> Write` 负责调度，请求支持 `Keep-Alive`
  - 更适合理解“网络接入层 + 高吞吐调度层”的组合
- `HighConcurrencyMiniWebServer`
  - Vert.x 非阻塞网络层
  - 业务逻辑仍然是同步 Handler
  - 更偏“高并发 + 同步业务”
- `AsyncMiniWebServer`
  - Vert.x 非阻塞网络层
  - 业务逻辑直接返回异步结果
  - 更偏“端到端异步处理链路”
- `RxMiniWebServer`
  - Netty 非阻塞网络层 + RxJava `Single`
  - 业务链路用响应式订阅模型驱动
  - 更适合理解“网络底座 + 响应式业务流”的组合

## 启动迷你 Servlet 容器

运行支持 `HttpServlet`、`Filter` 和 `Session` 的示例：

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.servlet.MiniServletContainerMain
```

默认端口为 `9191`，可访问：

- `http://localhost:9191/hello`
- `http://localhost:9191/hello?name=CodeBuddy`
- `http://localhost:9191/hello/profile?name=CodeBuddy`

发送 POST 请求：

```bash
curl -X POST http://localhost:9191/hello -d 'ping'
```

### Servlet 容器自定义端口

```bash
mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.servlet.MiniServletContainerMain -Dmini.servlet.port=8082
```

或：

```bash
MINI_SERVLET_PORT=8082 mvn compile exec:java -Dexec.mainClass=com.example.vertxdemo01.miniweb.servlet.MiniServletContainerMain
```

## 当前 Servlet 支持范围

这版容器已经支持一条更完整的 Servlet 运行链路：

- `HttpServlet` 生命周期
  - `init()`
  - `service()`
  - `destroy()`
- `Filter` 链
  - 支持按路径模式注册 `Filter`
  - 支持多个过滤器按注册顺序串联执行
- `HttpServletRequest` 的基础读取能力
  - 请求方法
  - URI / URL
  - Header
  - Query 参数
  - 表单参数
  - `getReader()` / `getInputStream()`
  - `getServletPath()` / `getPathInfo()`
  - `getCookies()`
  - `getSession()` / `getSession(boolean)`
  - `getRequestedSessionId()`
- `HttpServletResponse` 的基础输出能力
  - `setStatus()`
  - `setHeader()` / `addHeader()`
  - `addCookie()`
  - `getWriter()` / `getOutputStream()`
  - `sendError()`
  - `sendRedirect()`
- 基础 Session 管理
  - 自动分配 `JSESSIONID`
  - 基于 Cookie 关联会话
  - 支持 `setAttribute()` / `getAttribute()` / `invalidate()`
  - 支持 `changeSessionId()`

## 当前还不支持

这仍然是**教学版迷你容器**，还不是完整 Tomcat，因此暂时不支持：

- Listener
- 异步 Servlet
- 注解扫描与自动注册
- WAR 部署
- JSP
- 完整的 `ServletContext` / `HttpServletRequest` / `HttpServletResponse` 规范实现
- 静态资源与欢迎页
- 更完整的 Cookie 属性和 Session 失效策略

## 运行测试

```bash
mvn test
```

当前测试覆盖：

- Vert.x HTTP 服务
- 最小 Web 容器路由与前缀匹配
- BIO 容器路由与表单解析
- NIO 容器前缀路由与并发处理
- AIO 容器路由与并发接入
- Netty 容器前缀路由与并发处理
- NettyDisruptor 容器多阶段流水线、Keep-Alive、`/metrics`、异步路由、请求超时、Netty 背压控制、chunked 流式输出、Admission 限流/熔断、`Filter` / `Interceptor` 以及 RingBuffer 满载 `503` 行为
- 高并发容器路由与并行处理能力
- 异步容器前缀路由、请求超时、背压拒绝与 chunked 流式输出
- RxJava 容器异步响应与并发处理
- `HttpServlet` GET / POST / 默认方法控制
- `Filter` 链执行
- Session / Cookie 回传
- `getServletPath()` / `getPathInfo()`
# vertexdemo01
