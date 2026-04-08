## Vert.x 可以当做 Web 容器吗

### 结论

**可以，但要分语境看。**

- 如果你说的“Web 容器”是广义上的 HTTP 服务承载组件：**Vert.x 可以当 Web 容器使用**。
- 如果你说的“Web 容器”是像 `Tomcat` 那样完整实现 `Servlet` 规范的容器：**Vert.x 不等同于传统 Servlet 容器**。

更准确地说：

- `Vert.x` 更像 **异步、高并发的 Web 运行时 / HTTP 容器引擎**。
- `Tomcat` 更像 **标准 Servlet 容器**。

---

## Web 容器可以拆成哪几层

在这个项目里，一个 Web 容器大致可以拆成 4 层：

### 1. 网络接入层

负责：

- 监听端口
- 接收连接
- 读取 HTTP 请求
- 写回 HTTP 响应

这一层对应的技术可以是：

- Java `BIO`
- Java `NIO`
- Java `AIO`
- `Vert.x`

### 2. 协议适配层

负责：

- 把原始 HTTP 数据解析成项目里的 `HttpRequest`
- 把 `HttpResponse` 编码成网络响应字节

### 3. 路由分发层

负责：

- 根据 `HTTP Method + Path` 找到合适的处理器

这一层在项目里对应：

- `Router`
- `AsyncRouter`

### 4. 业务处理层

负责：

- 执行真正的业务逻辑
- 生成 `HttpResponse` 或异步结果

这一层在项目里对应：

- `MiniHandler`
- `AsyncMiniHandler`

---

## 这个项目里的类分别扮演什么角色

### `MiniWebServer`

- 自己负责网络接入
- 自己负责 HTTP 解析
- 再把请求交给 `Router`
- 属于“最原始、最教学型”的容器实现

### `BioMiniWebServer`

- 明确使用 Java `BIO`
- 适合对照理解阻塞式容器
- 重点是把“传统阻塞 IO 容器”单独抽出来看

### `NioMiniWebServer`

- 使用 Java `NIO`
- 通过 `Selector` 处理连接和读写事件
- 重点是理解“非阻塞事件驱动”的网络模型

### `AioMiniWebServer`

- 使用 Java `AIO`
- 通过异步 `Channel` 和 `CompletionHandler` 推进连接生命周期
- 重点是理解“异步回调驱动”的 IO 模型

### `HighConcurrencyMiniWebServer`

- 底层网络交给 `Vert.x`
- 自己负责把 `Vert.x` 的请求对象适配为项目里的 `HttpRequest`
- 业务仍然走同步的 `Router`
- 本质上是：**Vert.x 做底层容器引擎 + 你自己的同步容器抽象**

### `AsyncMiniWebServer`

- 底层网络也交给 `Vert.x`
- 但业务层升级为异步
- 请求交给 `AsyncRouter`
- 处理器直接返回 `CompletionStage<HttpResponse>`
- 本质上是：**Vert.x 做底层容器引擎 + 端到端异步业务模型**

---

## 放到这个项目里的一张对比表

| 对比项 | `BioMiniWebServer` | `NioMiniWebServer` | `AioMiniWebServer` | `HighConcurrencyMiniWebServer` | `AsyncMiniWebServer` | `Tomcat` |
|---|---|---|---|---|---|---|
| **底层模型** | Java BIO | Java NIO | Java AIO | Vert.x 非阻塞网络层 | Vert.x 非阻塞网络层 | Servlet 容器 |
| **网络 IO** | 阻塞 | 非阻塞 | 异步回调 | 非阻塞事件循环 | 非阻塞事件循环 | 对外体现为 Servlet 语义 |
| **业务处理方式** | 同步 | 同步 | 同步 | 同步 | **异步** | 同步/异步均可 |
| **请求分发** | `Router` | `Router` | `Router` | `Router` | `AsyncRouter` | `Servlet` / `Filter` |
| **主要目标** | 理解最原始容器 | 理解事件驱动 IO | 理解异步 Channel | 理解 Vert.x 高并发网络层 | 理解端到端异步处理 | 实现标准 Java Web 规范 |
| **是否是标准 Servlet 容器** | 否 | 否 | 否 | 否 | 否 | **是** |

---

## 为什么说 Vert.x 可以当做 Web 容器

因为从工程角度看，只要一个东西能完成这些职责：

- 监听 HTTP 端口
- 接收请求
- 管理连接
- 把请求交给业务逻辑
- 返回 HTTP 响应

它就已经在扮演 **Web 容器 / HTTP 容器** 的角色了。

而 `Vert.x` 在这个项目里确实做到了这些事情，所以它完全可以被视作：

**底层 Web 容器引擎**。

---

## 为什么又说 Vert.x 不等于 Tomcat

因为两者的重点不同。

### `Vert.x` 更关注

- 事件循环
- 非阻塞 IO
- 异步回调
- Future / Promise
- 高并发处理能力

### `Tomcat` 更关注

- `Servlet` 规范
- `HttpServletRequest` / `HttpServletResponse`
- `Filter`
- `Listener`
- `Session`
- `web.xml`
- JSP 等传统 Java Web 体系

所以：

- **如果你关心“高并发异步网络层”**，你会更多想到 `Vert.x`
- **如果你关心“标准 Servlet 生态兼容”**，你会更多想到 `Tomcat`

---

## 在这个项目里，最准确的定位

### `HighConcurrencyMiniWebServer`

可以理解成：

- `Vert.x` 负责底层 HTTP 连接和非阻塞网络处理
- 你的容器负责统一请求对象、响应对象和路由模型

所以它的定位是：

**基于 Vert.x 的同步迷你 Web 容器**

### `AsyncMiniWebServer`

可以理解成：

- `Vert.x` 负责底层网络
- 你的容器抽象负责统一异步路由接口
- 业务直接返回异步结果

所以它的定位是：

**基于 Vert.x 的异步迷你 Web 容器**

---

## 一句话记忆

### 从规范角度看

- `Tomcat` 是 **Servlet 容器**
- `Vert.x` 不是标准 Servlet 容器

### 从运行时角度看

- `Vert.x` 完全可以承担 **Web 容器 / HTTP 容器引擎** 的职责

### 从你这个项目的演进角度看

- `MiniWebServer`：理解最原始容器
- `BioMiniWebServer`：理解 Java `BIO`
- `NioMiniWebServer`：理解 Java `NIO`
- `AioMiniWebServer`：理解 Java `AIO`
- `HighConcurrencyMiniWebServer`：理解 `Vert.x` 做底层高并发容器
- `AsyncMiniWebServer`：理解端到端异步容器模型

---

## 最终结论

**Vert.x 可以当做 Web 容器来用，但更准确的定位是“异步高并发 Web 运行时 / HTTP 容器引擎”，而不是传统意义上的 Servlet 容器。**
