# vertxdemo01

一个最小可运行的 **Vert.x + Maven + Java 17** 示例项目。

## 环境要求

- JDK 17+
- Maven 3.9+

## 项目结构

```text
src
├── main
│   └── java/com/example/vertxdemo01
│       ├── Main.java
│       └── MainVerticle.java
└── test
    └── java/com/example/vertxdemo01
        └── MainVerticleTest.java
```

## 启动项目

在项目根目录执行：

```bash
mvn compile exec:java
```

启动成功后可访问：

- `http://localhost:8888/`
- `http://localhost:8888/health`

## 自定义端口

方式一：通过 JVM 参数指定端口

```bash
mvn compile exec:java -Dhttp.port=8080
```

方式二：通过环境变量指定端口

```bash
HTTP_PORT=8080 mvn compile exec:java
```

## 运行测试

```bash
mvn test
```

## 示例返回

访问 `/`：

```json
{"message":"Hello from Vert.x!","service":"vertxdemo01"}
```

访问 `/health`：

```json
{"status":"UP"}
```
