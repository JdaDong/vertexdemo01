package com.example.vertxdemo01.miniweb;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 一个真正异步语义的迷你 Web 容器。
 * <p>
 * 与 {@link HighConcurrencyMiniWebServer} 不同，这个容器要求业务逻辑直接返回
 * {@link CompletionStage}，因此更适合演示数据库调用、远程请求等异步链路。
 */
public final class AsyncMiniWebServer {

    private static final String SERVER_HEADER = "AsyncMiniWebServer/1.0";
    private static final long START_TIMEOUT_SECONDS = 5;
    private static final long STOP_TIMEOUT_SECONDS = 5;
    private static final int UNBOUNDED_MAX_IN_FLIGHT_REQUESTS = Integer.MAX_VALUE;

    private final int configuredPort;
    private final AsyncRouter router = new AsyncRouter();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger activeRequests = new AtomicInteger();
    private final Object shutdownMonitor = new Object();

    private volatile int maxInFlightRequests = UNBOUNDED_MAX_IN_FLIGHT_REQUESTS;
    private volatile long requestTimeoutMillis = 0L;

    private Vertx vertx;
    private HttpServer server;
    private int actualPort;

    public AsyncMiniWebServer(int port) {
        this.configuredPort = port;
        this.actualPort = port;
    }

    public AsyncRouter router() {
        return router;
    }

    public int maxInFlightRequests() {
        return maxInFlightRequests;
    }

    public long requestTimeoutMillis() {
        return requestTimeoutMillis;
    }

    public AsyncMiniWebServer maxInFlightRequests(int maxInFlightRequests) {
        if (maxInFlightRequests < 1) {
            throw new IllegalArgumentException("maxInFlightRequests must be positive");
        }
        this.maxInFlightRequests = maxInFlightRequests;
        return this;
    }

    public AsyncMiniWebServer requestTimeout(long timeout, TimeUnit unit) {
        if (timeout < 1L) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        if (unit == null) {
            throw new IllegalArgumentException("unit must not be null");
        }
        this.requestTimeoutMillis = Math.max(1L, unit.toMillis(timeout));
        return this;
    }

    public synchronized void start() throws IOException {
        if (running.get()) {
            return;
        }

        Vertx localVertx = Vertx.vertx();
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

        awaitLatch(latch, START_TIMEOUT_SECONDS, "Timed out while starting AsyncMiniWebServer");
        Throwable failure = failureRef.get();
        if (failure != null) {
            throw toIOException("Failed to start AsyncMiniWebServer", failure);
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
        RequestCompletion completion = tryBeginRequest();
        if (completion == null) {
            failResponse(
                request.response(),
                503,
                "Backpressure limit exceeded",
                null,
                null,
                "backpressure_limit"
            );
            return;
        }

        request.exceptionHandler(error -> failResponse(
            request.response(),
            400,
            "Bad request: " + error.getMessage(),
            completion,
            null,
            null
        ));
        request.bodyHandler(bodyBuffer -> dispatchAsync(request, bodyBuffer, completion));
    }

    private void dispatchAsync(HttpServerRequest request, Buffer bodyBuffer, RequestCompletion completion) {
        Vertx currentVertx = vertx;
        if (currentVertx == null || !running.get()) {
            failResponse(request.response(), 503, "Server is stopping", completion, null, "server_stopping");
            return;
        }

        final HttpRequest httpRequest;
        try {
            httpRequest = adaptRequest(request, bodyBuffer);
        } catch (Exception requestException) {
            failResponse(request.response(), 400, "Bad request: " + requestException.getMessage(), completion, null, null);
            return;
        }

        CompletionStage<HttpResponse> stage;
        try {
            stage = applyRequestTimeout(router.dispatch(httpRequest));
        } catch (Exception routeException) {
            failResponse(request.response(), 500, "Handler error: " + routeException.getMessage(), completion, null, null);
            return;
        }

        stage.whenComplete((response, error) -> currentVertx.runOnContext(ignored -> {
            if (error != null) {
                Throwable actual = unwrap(error);
                if (actual instanceof TimeoutException) {
                    failResponse(request.response(), 504, "Request timed out", completion, "true", null);
                    return;
                }
                failResponse(request.response(), 500, "Handler error: " + actual.getMessage(), completion, null, null);
                return;
            }
            writeResponse(request.response(), ensureResponse(response), completion);
        }));
    }

    private CompletionStage<HttpResponse> applyRequestTimeout(CompletionStage<HttpResponse> stage) {
        if (stage == null) {
            return CompletableFuture.failedFuture(new IllegalStateException("Async handler returned null stage"));
        }
        long timeoutMillis = requestTimeoutMillis;
        if (timeoutMillis <= 0L) {
            return stage;
        }
        return stage.toCompletableFuture().orTimeout(timeoutMillis, TimeUnit.MILLISECONDS);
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

    private void writeResponse(HttpServerResponse target, HttpResponse source, RequestCompletion completion) {
        if (target.ended()) {
            completion.finish();
            return;
        }

        if (source instanceof StreamingHttpResponse streamingResponse) {
            writeStreamingResponse(target, streamingResponse, completion);
            return;
        }

        applyResponseHeaders(target, source);
        completeWhenDone(target.end(Buffer.buffer(source.bodyBytesCopy())), completion);
    }

    private void writeStreamingResponse(HttpServerResponse target,
                                        StreamingHttpResponse response,
                                        RequestCompletion completion) {
        applyResponseHeaders(target, response);
        target.setChunked(true);
        target.putHeader("X-Async-Streaming", "true");

        CompletionStage<Void> stage;
        try {
            stage = response.bodyWriter().writeTo(new VertxStreamResponseWriter(vertx, target));
        } catch (Exception streamException) {
            failStreamingResponse(target, streamException, completion);
            return;
        }

        CompletionStage<Void> effectiveStage = stage == null ? CompletableFuture.completedFuture(null) : stage;
        effectiveStage.whenComplete((ignored, error) -> {
            Vertx currentVertx = vertx;
            if (currentVertx == null) {
                completion.finish();
                return;
            }
            currentVertx.runOnContext(event -> {
                if (error != null) {
                    failStreamingResponse(target, unwrap(error), completion);
                    return;
                }
                if (target.ended()) {
                    completion.finish();
                    return;
                }
                completeWhenDone(target.end(), completion);
            });
        });
    }

    private void failStreamingResponse(HttpServerResponse response, Throwable error, RequestCompletion completion) {
        try {
            if (!response.ended()) {
                response.end();
            }
        } finally {
            completion.finish();
        }
    }

    private void applyResponseHeaders(HttpServerResponse target, HttpResponse source) {
        target.setStatusCode(source.statusCode());
        target.setStatusMessage(source.reasonPhrase());
        source.headers().forEach((name, values) -> {
            if ("Connection".equalsIgnoreCase(name) || "Content-Length".equalsIgnoreCase(name)) {
                return;
            }
            values.forEach(value -> target.headers().add(name, value));
        });
    }

    private HttpResponse ensureResponse(HttpResponse response) {
        if (response != null) {
            return response;
        }
        return new HttpResponse()
            .header("Server", SERVER_HEADER)
            .status(204)
            .body(new byte[0], null);
    }

    private void failResponse(HttpServerResponse response,
                              int statusCode,
                              String message,
                              RequestCompletion completion,
                              String timeoutHeader,
                              String rejectionReason) {
        if (response.ended()) {
            if (completion != null) {
                completion.finish();
            }
            return;
        }

        response.setStatusCode(statusCode)
            .putHeader("Content-Type", "text/plain; charset=UTF-8")
            .putHeader("Server", SERVER_HEADER);
        if (timeoutHeader != null) {
            response.putHeader("X-Async-Timeout", timeoutHeader);
        }
        if (statusCode == 503) {
            response.putHeader("X-Async-Rejected-Reason", "backpressure_limit");
        }
        completeWhenDone(response.end(message == null ? "" : message), completion);
    }

    private void completeWhenDone(Future<Void> future, RequestCompletion completion) {
        if (future == null) {
            if (completion != null) {
                completion.finish();
            }
            return;
        }
        future.onComplete(ignored -> {
            if (completion != null) {
                completion.finish();
            }
        });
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

    private RequestCompletion tryBeginRequest() {
        while (true) {
            int currentActive = activeRequests.get();
            if (maxInFlightRequests != UNBOUNDED_MAX_IN_FLIGHT_REQUESTS && currentActive >= maxInFlightRequests) {
                return null;
            }
            if (activeRequests.compareAndSet(currentActive, currentActive + 1)) {
                return new RequestCompletion();
            }
        }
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

    private Throwable unwrap(Throwable error) {
        if (error instanceof CompletionException completionException && completionException.getCause() != null) {
            return completionException.getCause();
        }
        return error;
    }

    private final class VertxStreamResponseWriter implements StreamResponseWriter {

        private final Vertx currentVertx;
        private final HttpServerResponse response;

        private VertxStreamResponseWriter(Vertx currentVertx, HttpServerResponse response) {
            this.currentVertx = currentVertx;
            this.response = response;
        }

        @Override
        public CompletionStage<Void> write(String chunk) {
            return write(Buffer.buffer(chunk == null ? "" : chunk, StandardCharsets.UTF_8.name()));
        }

        @Override
        public CompletionStage<Void> write(byte[] chunk) {
            return write(Buffer.buffer(chunk == null ? new byte[0] : chunk));
        }

        private CompletionStage<Void> write(Buffer buffer) {
            CompletableFuture<Void> future = new CompletableFuture<>();
            if (currentVertx == null) {
                future.completeExceptionally(new IllegalStateException("Vertx is not available"));
                return future;
            }
            currentVertx.runOnContext(ignored -> {
                if (response.ended()) {
                    future.completeExceptionally(new IllegalStateException("Response already ended"));
                    return;
                }
                response.write(buffer).onComplete(writeResult -> {
                    if (writeResult.failed()) {
                        future.completeExceptionally(writeResult.cause());
                        return;
                    }
                    if (response.writeQueueFull()) {
                        response.drainHandler(done -> {
                            response.drainHandler(null);
                            future.complete(null);
                        });
                        return;
                    }
                    future.complete(null);
                });
            });
            return future;
        }
    }

    private final class RequestCompletion {

        private final AtomicBoolean completed = new AtomicBoolean(false);

        private void finish() {
            if (completed.compareAndSet(false, true)) {
                AsyncMiniWebServer.this.requestCompleted();
            }
        }
    }
}
