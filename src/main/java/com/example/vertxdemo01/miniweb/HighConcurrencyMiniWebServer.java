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
import java.util.concurrent.atomic.AtomicInteger;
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

        HttpServer currentServer = server;
        Vertx currentVertx = vertx;

        server = null;
        vertx = null;
        actualPort = configuredPort;

        closeServer(currentServer);
        awaitActiveRequests();
        closeVertx(currentVertx);
    }

    public int port() {
        return server == null ? configuredPort : actualPort;
    }

    private void handleRequest(HttpServerRequest request) {
        RequestCompletion completion = beginRequest();
        request.exceptionHandler(error -> failResponse(request.response(), 400, "Bad request: " + error.getMessage(), completion));
        request.bodyHandler(bodyBuffer -> dispatchAsync(request, bodyBuffer, completion));
    }

    private void dispatchAsync(HttpServerRequest request, Buffer bodyBuffer, RequestCompletion completion) {
        Vertx currentVertx = vertx;
        if (currentVertx == null || !running.get()) {
            failResponse(request.response(), 503, "Server is stopping", completion);
            return;
        }

        currentVertx.executeBlocking(() -> buildHttpResponse(request, bodyBuffer), false)
            .onSuccess(response -> {
                try {
                    writeResponse(request.response(), response);
                } finally {
                    completion.finish();
                }
            })
            .onFailure(error -> failResponse(request.response(), 500, "Handler error: " + error.getMessage(), completion));
    }

    private HttpResponse buildHttpResponse(HttpServerRequest request, Buffer bodyBuffer) {
        HttpResponse response = new HttpResponse()
            .header("Server", "HighConcurrencyMiniWebServer/1.0");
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
        source.headers().forEach((name, values) -> {
            if ("Connection".equalsIgnoreCase(name)) {
                return;
            }
            values.forEach(value -> target.headers().add(name, value));
        });
        target.end(Buffer.buffer(source.bodyBytesCopy()));
    }

    private void failResponse(HttpServerResponse response, int statusCode, String message, RequestCompletion completion) {
        try {
            if (response.ended()) {
                return;
            }
            response.setStatusCode(statusCode)
                .putHeader("Content-Type", "text/plain; charset=UTF-8")
                .putHeader("Server", "HighConcurrencyMiniWebServer/1.0")
                .end(message == null ? "" : message);
        } finally {
            completion.finish();
        }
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

    private RequestCompletion beginRequest() {
        activeRequests.incrementAndGet();
        return new RequestCompletion();
    }

    private void requestCompleted() {
        if (activeRequests.decrementAndGet() == 0) {
            synchronized (shutdownMonitor) {
                shutdownMonitor.notifyAll();
            }
        }
    }

    private void awaitActiveRequests() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(STOP_TIMEOUT_SECONDS);
        synchronized (shutdownMonitor) {
            while (activeRequests.get() > 0) {
                long remainingNanos = deadline - System.nanoTime();
                if (remainingNanos <= 0) {
                    return;
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(shutdownMonitor, remainingNanos);
                } catch (InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private void closeServer(HttpServer currentServer) {
        if (currentServer == null) {
            return;
        }
        try {
            currentServer.close()
                .toCompletionStage()
                .toCompletableFuture()
                .get(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception exception) {
            // ignore during shutdown
        }
    }

    private void closeVertx(Vertx currentVertx) {
        if (currentVertx == null) {
            return;
        }
        try {
            currentVertx.close()
                .toCompletionStage()
                .toCompletableFuture()
                .get(STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Exception exception) {
            // ignore during shutdown
        }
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

    private IOException toIOException(String message, Throwable cause) {
        if (cause instanceof IOException ioException) {
            return ioException;
        }
        if (cause instanceof UncheckedIOException uncheckedIOException) {
            return uncheckedIOException.getCause();
        }
        return new IOException(message, cause);
    }

    private final class RequestCompletion {

        private final AtomicBoolean completed = new AtomicBoolean(false);

        private void finish() {
            if (completed.compareAndSet(false, true)) {
                HighConcurrencyMiniWebServer.this.requestCompleted();
            }
        }
    }
}
