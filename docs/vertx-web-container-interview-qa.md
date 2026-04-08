## Vert.x 与 Web 容器：面试问答版

### Q1：`Vert.x` 可以当做 Web 容器吗？

**答：可以，但要分语境。**

如果从广义上说，只要一个组件能够：

- 监听 HTTP 端口
- 接收请求
- 分发请求
- 返回响应

那它就已经在承担 Web 容器或者 HTTP 容器的职责了。`Vert.x` 完全具备这些能力，所以它可以当做 Web 容器来使用。

但如果从狭义上说，面试官指的是像 `Tomcat` 那样实现 `Servlet` 规范的传统 Java Web 容器，那 `Vert.x` 就不属于标准 Servlet 容器。

---

### Q2：那 `Vert.x` 和 `Tomcat` 的区别是什么？

**答：核心区别在定位不同。**

- `Tomcat` 的重点是 **Servlet 规范兼容**
  - 支持 `HttpServlet`
  - 支持 `Filter`、`Listener`、`Session`
  - 更偏传统 Java Web 体系

- `Vert.x` 的重点是 **异步、非阻塞、高并发处理能力**
  - 事件循环
  - 非阻塞网络 IO
  - Future / Promise / 回调式异步编排
  - 更适合高并发服务、网关、实时系统

一句话概括：

- `Tomcat` 更像 **标准 Servlet 容器**
- `Vert.x` 更像 **异步高并发 Web 运行时 / HTTP 容器引擎**

---

### Q3：为什么很多人说 `Vert.x` 不是 Web 容器？

**答：因为很多人默认把“Web 容器”理解成“Servlet 容器”。**

在 Java 面试语境里，提到 Web 容器，很多面试官脑子里默认想到的是：

- `Tomcat`
- `Jetty`
- `Undertow`

也就是实现 `Servlet` 标准的容器。

而 `Vert.x` 默认不是围绕 `Servlet` 规范设计的，所以大家会说它“不是传统意义上的 Web 容器”。

但从工程职责看，它完全可以承担 HTTP 容器的角色。

---

### Q4：如果面试官问“`Vert.x` 算不算容器”，怎么回答更稳？

**答：可以这样回答：**

`Vert.x` 可以承担 Web 容器的职责，但它不是传统 Servlet 容器。它更偏异步、非阻塞的 Web 运行时，适合高并发场景；而像 `Tomcat` 这样的容器，更强调对 Servlet 规范的实现和兼容。

这个回答的好处是：

- 不会把 `Vert.x` 说窄了
- 也不会把它和 `Tomcat` 混为一谈

---

### Q5：`Vert.x` 和 `BIO / NIO / AIO` 是什么关系？

**答：`BIO / NIO / AIO` 是 Java 原生 IO 模型，`Vert.x` 是更高层的框架。**

可以这样理解：

- `BIO / NIO / AIO` 解决的是：
  - 连接怎么收
  - 数据怎么读写
  - IO 模型怎么组织

- `Vert.x` 解决的是：
  - 怎么把非阻塞网络能力封装成更好用的 Web 编程模型
  - 怎么做事件循环
  - 怎么做异步任务编排
  - 怎么在高并发下保持吞吐量

所以：

- `BIO / NIO / AIO` 更偏 **底层 IO 模型**
- `Vert.x` 更偏 **上层异步运行框架**

---

### Q6：在项目里，`Vert.x` 扮演的到底是什么角色？

**答：在这个项目里，`Vert.x` 扮演的是底层 HTTP 容器引擎的角色。**

比如：

- `HighConcurrencyMiniWebServer`
- `AsyncMiniWebServer`

这两个类都是：

- 让 `Vert.x` 负责监听端口、接收请求、处理非阻塞网络事件
- 再把请求适配成项目自己的 `HttpRequest`
- 再交给项目自己的 `Router` 或 `AsyncRouter`

所以在这个项目里，可以把 `Vert.x` 理解成：

**底层网络与 HTTP 承载层**。

---

### Q7：`HighConcurrencyMiniWebServer` 和 `AsyncMiniWebServer` 的区别是什么？

**答：前者是异步网络 + 同步业务，后者是异步网络 + 异步业务。**

#### `HighConcurrencyMiniWebServer`

- 底层使用 `Vert.x` 非阻塞网络
- 路由仍然是同步 `Router`
- 同步业务逻辑会转交到 worker 线程池执行

所以它的特点是：

**网络层高并发，但业务代码仍然是同步风格。**

#### `AsyncMiniWebServer`

- 底层也是 `Vert.x` 非阻塞网络
- 使用 `AsyncRouter`
- 处理器直接返回 `CompletionStage<HttpResponse>`

所以它的特点是：

**网络层和业务层都是异步风格。**

---

### Q8：为什么 `Vert.x` 更适合高并发场景？

**答：因为它的核心是事件循环 + 非阻塞 IO。**

传统阻塞模型下，一个连接可能要占用一个线程；连接多了，线程切换和资源消耗就会变重。

而 `Vert.x` 通过：

- 事件循环
- 非阻塞 IO
- 异步回调 / Future

让少量线程就能管理大量连接，从而更适合：

- API 网关
- 即时通信
- 高并发 HTTP 服务
- 需要大量异步调用的系统

---

### Q9：那 `Vert.x` 能替代 `Tomcat` 吗？

**答：要看需求，不能简单说替代。**

如果你的目标是：

- 做高并发 API 服务
- 做异步链路服务
- 做事件驱动系统

那 `Vert.x` 很合适。

如果你的目标是：

- 跑标准 Servlet 应用
- 依赖传统 Java Web 生态
- 需要完整 `Servlet` 规范支持

那 `Tomcat` 这类 Servlet 容器更合适。

所以它们不是简单替代关系，而是 **定位不同**。

---

### Q10：如果让我用一句话总结，怎么说？

**答：可以这样说：**

`Vert.x` 可以承担 Web 容器的职责，但它更准确的定位是异步高并发 Web 运行时，而不是传统意义上实现 Servlet 规范的容器。

---

## 30 秒面试短答版

如果面试官只给你很短时间，可以直接答：

`Vert.x` 可以当 Web 容器来用，因为它能监听端口、接收 HTTP 请求、路由分发并返回响应。但它不是传统 Servlet 容器，不像 `Tomcat` 那样主要围绕 `Servlet` 规范设计。更准确地说，`Vert.x` 是一个异步、非阻塞、高并发的 Web 运行时或 HTTP 容器引擎。

---

## 适合追问时继续展开的关键词

如果面试官继续追问，你可以顺着这些关键词展开：

- `Servlet` 容器 vs HTTP 容器
- 事件循环
- 非阻塞 IO
- worker 线程池
- 同步业务 vs 异步业务
- `BIO / NIO / AIO` 与 `Vert.x` 的层次差异
- `HighConcurrencyMiniWebServer` 与 `AsyncMiniWebServer` 的区别

---

## 结合本项目的一句话说明

在本项目里，`BioMiniWebServer`、`NioMiniWebServer`、`AioMiniWebServer` 是基于 Java 原生 IO 模型自己实现的教学型容器；`HighConcurrencyMiniWebServer` 和 `AsyncMiniWebServer` 则是把 `Vert.x` 作为底层高并发 HTTP 引擎，再在上面封装自己的路由与请求响应抽象。
