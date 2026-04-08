error id: file://<WORKSPACE>/src/main/java/com/example/vertxdemo01/miniweb/HighConcurrencyMiniWebServer.java
file://<WORKSPACE>/src/main/java/com/example/vertxdemo01/miniweb/HighConcurrencyMiniWebServer.java
### com.thoughtworks.qdox.parser.ParseException: syntax error @[257,42]

error in qdox parser
file content:
```java
offset: 9302
uri: file://<WORKSPACE>/src/main/java/com/example/vertxdemo01/miniweb/HighConcurrencyMiniWebServer.java
text:
```scala
package com.example.vertxdemo01.miniweb;

import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.core.http.HttpServerResponse;
import io.vertx.core.http.HttpVersion;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 一个更偏高并发场景的迷你 Web 容器实现。
 * <p>
 * 它保持和 {@link MiniWebServer} 相近的路由使用方式，但底层改为 Vert.x 的非阻塞 HttpServer，
 * 由事件循环负责网络连接处理，再把同步业务处理转交给 worker 线程池执行，避免“每个连接一个线程”。
 */
public final class HighConcurrencyMiniWebServer {

    private static final long START_TIMEOUT_SECONDS = 5;
    private static final long STOP_TIMEOUT_SECONDS = 5;

    private final int configuredPort;
    private final int workerPoolSize;
    private final Router router = new Router();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger activeRequests = new AtomicInteger();
    private final Object shutdownMonitor = new Object();

    private Vertx vertx;
    private HttpServer server;
    private int actualPort;

    public HighConcurrencyMiniWebServer(int port) {
        this(port, Math.max(32, Runtime.getRuntime().availableProcessors() * 8));
    }

    public HighConcurrencyMiniWebServer(int port, int workerPoolSize) {
        if (workerPoolSize < 1) {
            throw new IllegalArgumentException("workerPoolSize must be positive");
        }
        this.configuredPort = port;
        this.workerPoolSize = workerPoolSize;
        this.actualPort = port;
    }

    public Router router() {
        return router;
    }

    public int workerPoolSize() {
        return workerPoolSize;
    }

    public synchronized void start() throws IOException {
        if (running.get()) {
            return;
        }

        Vertx localVertx = Vertx.vertx(new VertxOptions().setWorkerPoolSize(workerPoolSize));
        HttpServer localServer = localVertx.createHttpServer(new HttpServerOptions()
            .setCompressionSupported(true)
            .setHandle100ContinueAutomatically(true));

        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<Throwable> failureRef = new AtomicReference<>();

        localServer.requestHandler(this::handleRequest)
            .listen(configuredPort)
            .onSuccess(startedServer -> {
                this.vertx = localVertx;
                this.server = startedServer;
                this.actualPort = startedServer.actualPort();
                running.set(true);
                latch.countDown();
            })
            .onFailure(error -> {
                failureRef.set(error);
                localVertx.close();
                latch.countDown();
            });

        awaitLatch(latch, START_TIMEOUT_SECONDS, "Timed out while starting HighConcurrencyMiniWebServer");
        Throwable failure = failureRef.get();
        if (failure != null) {
            throw toIOException("Failed to start HighConcurrencyMiniWebServer", failure);
        }
    }

    public synchronized void stop() {
        if (!running.getAndSet(false)) {
            return;
        }

        Vertx currentVertx = vertx;
        HttpServer currentServer = server;

        vertx = null;
        server = null;
        actualPort = configuredPort;

        closeServer(currentServer);
        awaitActiveRequests();
        closeVertx(currentVertx);
    }

    public int port() {
        return server == null ? configuredPort : actualPort;
    }

    private void handleRequest(HttpServerRequest request) {
        request.exceptionHandler(error -> failResponse(request.response(), 400, "Bad request: " + error.getMessage()));
        request.bodyHandler(bodyBuffer -> dispatchAsync(request, bodyBuffer));
    }

    private void dispatchAsync(HttpServerRequest request, Buffer bodyBuffer) {
        Vertx currentVertx = vertx;
        if (currentVertx == null) {
            failResponse(request.response(), 503, "Server is stopping");
            return;
        }

        currentVertx.executeBlocking(() -> buildHttpResponse(request, bodyBuffer), false)
            .onSuccess(response -> writeResponse(request.response(), response))
            .onFailure(error -> failResponse(request.response(), 500, "Handler error: " + error.getMessage()));
    }

    private HttpResponse buildHttpResponse(HttpServerRequest request, Buffer bodyBuffer) {
        HttpResponse response = new HttpResponse();
        try {
            HttpRequest httpRequest = adaptRequest(request, bodyBuffer);
            try {
                router.dispatch(httpRequest, response);
            } catch (Exception handlerException) {
                response.status(500).text("Handler error: " + handlerException.getMessage());
            }
        } catch (Exception requestException) {
            response.status(400).text("Bad request: " + requestException.getMessage());
        }
        return response;
    }

    private HttpRequest adaptRequest(HttpServerRequest request, Buffer bodyBuffer) {
        String body = bodyBuffer.toString(StandardCharsets.UTF_8);
        Map<String, String> headers = new LinkedHashMap<>();
        request.headers().forEach(entry -> headers.put(entry.getKey(), entry.getValue()));

        String path = PathPatternMatcher.normalizePath(request.path());
        String queryString = request.query();
        Map<String, List<String>> parameters = parseParameters(queryString);
        String contentType = firstHeader(headers, "Content-Type");
        if (contentType != null && contentType.startsWith("application/x-www-form-urlencoded") && !body.isBlank()) {
            mergeParameters(parameters, parseParameters(body));
        }

        return new HttpRequest(
            HttpMethod.from(request.method().name()),
            request.uri(),
            path,
            queryString,
            versionText(request.version()),
            headers,
            parameters,
            body
        );
    }

    private void writeResponse(HttpServerResponse target, HttpResponse source) {
        if (target.ended()) {
            return;
        }

        target.setStatusCode(source.statusCode());
        target.setStatusMessage(source.reasonPhrase());
        source.headers().forEach((name, values) -> values.forEach(value -> target.headers().add(name, value)));
        target.end(Buffer.buffer(source.bodyBytesCopy()));
    }

    private void failResponse(HttpServerResponse response, int statusCode, String message) {
        if (response.ended()) {
            return;
        }
        response.setStatusCode(statusCode)
            .putHeader("Content-Type", "text/plain; charset=UTF-8")
            .end(message == null ? "" : message);
    }

    private Map<String, List<String>> parseParameters(String raw) {
        Map<String, List<String>> parameters = new LinkedHashMap<>();
        if (raw == null || raw.isBlank()) {
            return parameters;
        }

        String[] parts = raw.split("&");
        for (String part : parts) {
            if (part.isBlank()) {
                continue;
            }

            String[] keyValue = part.split("=", 2);
            String key = decodeComponent(keyValue[0]);
            String value = keyValue.length > 1 ? decodeComponent(keyValue[1]) : "";
            parameters.computeIfAbsent(key, ignored -> new ArrayList<>()).add(value);
        }
        return parameters;
    }

    private void mergeParameters(Map<String, List<String>> target, Map<String, List<String>> source) {
        source.forEach((key, values) -> target.computeIfAbsent(key, ignored -> new ArrayList<>()).addAll(values));
    }

    private String decodeComponent(String value) {
        return URLDecoder.decode(value, StandardCharsets.UTF_8);
    }

    private String firstHeader(Map<String, String> headers, String name) {
        return headers.entrySet().stream()
            .filter(entry -> entry.getKey().equalsIgnoreCase(name))
            .map(Map.Entry::getValue)
            .findFirst()
            .orElse(null);
    }

    private String versionText(HttpVersion version) {
        return switch (version) {
            case HTTP_1_0 -> "HTTP/1.0";
            case HTTP_1_1 -> "HTTP/1.1";
            case HTTP_2 -> "HTTP/2.0";
            default -> "HTTP/1.1";
        };
    }

    private void awaitLatch(CountDownLatch latch, long timeoutSeconds, String timeoutMessage) throws IOException {
        try {
            boolean completed = latch.await(timeoutSeconds, TimeUnit.SECONDS);
            if (!completed) {
                throw new IOException(timeoutMessage);
            }
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            throw new IOException(timeoutMessage, interruptedException);
        }
    }

    private IOException toIOException(Stri@@ng message, Throwable cause) {
        if (cause instanceof IOException ioException) {
            return ioException;
        }
        if (cause instanceof UncheckedIOException uncheckedIOException) {
            return uncheckedIOException.g
```

```



#### Error stacktrace:

```
com.thoughtworks.qdox.parser.impl.Parser.yyerror(Parser.java:2025)
	com.thoughtworks.qdox.parser.impl.Parser.yyparse(Parser.java:2147)
	com.thoughtworks.qdox.parser.impl.Parser.parse(Parser.java:2006)
	com.thoughtworks.qdox.library.SourceLibrary.parse(SourceLibrary.java:232)
	com.thoughtworks.qdox.library.SourceLibrary.parse(SourceLibrary.java:190)
	com.thoughtworks.qdox.library.SourceLibrary.addSource(SourceLibrary.java:94)
	com.thoughtworks.qdox.library.SourceLibrary.addSource(SourceLibrary.java:89)
	com.thoughtworks.qdox.library.SortedClassLibraryBuilder.addSource(SortedClassLibraryBuilder.java:162)
	com.thoughtworks.qdox.JavaProjectBuilder.addSource(JavaProjectBuilder.java:174)
	scala.meta.internal.mtags.JavaMtags.indexRoot(JavaMtags.scala:49)
	scala.meta.internal.metals.SemanticdbDefinition$.foreachWithReturnMtags(SemanticdbDefinition.scala:99)
	scala.meta.internal.metals.Indexer.indexSourceFile(Indexer.scala:560)
	scala.meta.internal.metals.Indexer.$anonfun$reindexWorkspaceSources$3(Indexer.scala:691)
	scala.meta.internal.metals.Indexer.$anonfun$reindexWorkspaceSources$3$adapted(Indexer.scala:688)
	scala.collection.IterableOnceOps.foreach(IterableOnce.scala:630)
	scala.collection.IterableOnceOps.foreach$(IterableOnce.scala:628)
	scala.collection.AbstractIterator.foreach(Iterator.scala:1313)
	scala.meta.internal.metals.Indexer.reindexWorkspaceSources(Indexer.scala:688)
	scala.meta.internal.metals.MetalsLspService.$anonfun$onChange$2(MetalsLspService.scala:940)
	scala.runtime.java8.JFunction0$mcV$sp.apply(JFunction0$mcV$sp.scala:18)
	scala.concurrent.Future$.$anonfun$apply$1(Future.scala:691)
	scala.concurrent.impl.Promise$Transformation.run(Promise.scala:500)
	java.base/java.util.concurrent.ThreadPoolExecutor.runWorker(ThreadPoolExecutor.java:1090)
	java.base/java.util.concurrent.ThreadPoolExecutor$Worker.run(ThreadPoolExecutor.java:614)
	java.base/java.lang.Thread.run(Thread.java:1516)
```
#### Short summary: 

QDox parse error in file://<WORKSPACE>/src/main/java/com/example/vertxdemo01/miniweb/HighConcurrencyMiniWebServer.java