package com.example.vertxdemo01.miniweb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertIterableEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;

class NettyDisruptorMiniWebServerTest {

    @Test
    void shouldServePrefixRouteAndFormRequest() throws Exception {
        int port = randomPort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port);
        server.router().post("/api/*", (request, response) -> response.text(
            request.path() + "|" + request.parameter("source") + "|" + request.parameter("name")
        ));

        try {
            server.start();

            HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + server.port() + "/api/orders?source=query"))
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .timeout(Duration.ofSeconds(3))
                    .POST(HttpRequest.BodyPublishers.ofString("name=alice"))
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );

            assertEquals(200, response.statusCode());
            assertEquals("/api/orders|query|alice", response.body());
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldExposeMultiStagePipelineHeaders() throws Exception {
        int port = randomPort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port, 4, 16);
        server.router().get("/pipeline", (request, response) -> response.text("ok"));

        try {
            server.start();

            HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + server.port() + "/pipeline"))
                    .timeout(Duration.ofSeconds(3))
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );

            assertEquals(200, response.statusCode());
            assertEquals("ok", response.body());
            assertEquals(
                "admission>route>business>after>write",
                response.headers().firstValue("X-Disruptor-Stages").orElseThrow()
            );
            assertTrue(response.headers().firstValueAsLong("X-Disruptor-Sequence").orElseThrow() >= 0L);
            assertTrue(response.headers().firstValueAsLong("X-Disruptor-Elapsed-Micros").orElseThrow() >= 0L);
            assertTrue(response.headers().firstValue("X-Disruptor-Stage-Elapsed-Micros").orElseThrow().contains("write="));
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldExposeMetricsEndpoint() throws Exception {
        int port = randomPort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port, 4, 16);
        server.router().get("/work", (request, response) -> response.text("done"));

        try {
            server.start();

            HttpResponse<String> okResponse = sendRequest(server.port(), "/work");
            HttpResponse<String> missingResponse = sendRequest(server.port(), "/missing");
            HttpResponse<String> metricsResponse = sendRequest(server.port(), "/metrics");

            assertEquals(200, okResponse.statusCode());
            assertEquals(404, missingResponse.statusCode());
            assertEquals(200, metricsResponse.statusCode());
            assertTrue(metricsResponse.headers().firstValue("content-type").orElseThrow().startsWith("text/plain"));

            String metricsBody = metricsResponse.body();
            assertTrue(readMetricValue(metricsBody, "netty_disruptor_requests_total") >= 2L);
            assertTrue(readMetricValue(metricsBody, "netty_disruptor_requests_published_total") >= 2L);
            assertEquals(0L, readMetricValue(metricsBody, "netty_disruptor_requests_rejected_total"));
            assertEquals(16L, readMetricValue(metricsBody, "netty_disruptor_ring_buffer_size"));
            assertTrue(readMetricValue(metricsBody, "netty_disruptor_responses_total{status_family=\"2xx\"}") >= 1L);
            assertTrue(readMetricValue(metricsBody, "netty_disruptor_responses_total{status_family=\"4xx\"}") >= 1L);
            assertTrue(readMetricValue(metricsBody, "netty_disruptor_stage_duration_count{stage=\"admission\"}") >= 2L);
            assertTrue(readMetricValue(metricsBody, "netty_disruptor_stage_duration_avg_micros{stage=\"business\"}") >= 0L);
            assertTrue(metricsResponse.headers().firstValue("X-Disruptor-Stage-Elapsed-Micros").orElseThrow().contains("write="));
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldRejectRequestWhenAdmissionConcurrencyLimitExceeded() throws Exception {
        int port = randomPort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port, 4, 16)
            .maxInFlightRequests(1);
        CountDownLatch startedLatch = new CountDownLatch(1);
        CountDownLatch releaseLatch = new CountDownLatch(1);
        server.router().get("/limited", (request, response) -> {
            startedLatch.countDown();
            if (!releaseLatch.await(2, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting to release limited request");
            }
            response.text("ok");
        });

        try {
            server.start();

            ExecutorService executor = Executors.newFixedThreadPool(2);
            try {
                CompletableFuture<HttpResponse<String>> first = CompletableFuture.supplyAsync(
                    () -> sendRequest(server.port(), "/limited"),
                    executor
                );
                assertTrue(startedLatch.await(2, TimeUnit.SECONDS), "首个请求没有进入业务处理阶段");

                HttpResponse<String> rejected = sendRequest(server.port(), "/limited");
                assertEquals(503, rejected.statusCode());
                assertTrue(rejected.body().contains("Admission concurrency limit exceeded"));
                assertEquals(
                    "admission_limit",
                    rejected.headers().firstValue("X-Disruptor-Rejected-Reason").orElseThrow()
                );

                releaseLatch.countDown();
                assertEquals(200, first.get(3, TimeUnit.SECONDS).statusCode());

                HttpResponse<String> metricsResponse = sendRequest(server.port(), "/metrics");
                assertTrue(
                    readMetricValue(metricsResponse.body(), "netty_disruptor_admission_rejections_total{reason=\"admission_limit\"}") >= 1L
                );
            } finally {
                executor.shutdownNow();
            }
        } finally {
            releaseLatch.countDown();
            server.stop();
        }
    }

    @Test
    void shouldOpenCircuitBreakerAfterConsecutiveHandlerFailures() throws Exception {
        int port = randomPort();
        AtomicBoolean failMode = new AtomicBoolean(true);
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port, 4, 16)
            .circuitBreaker(2, 500);
        server.router().get("/unstable", (request, response) -> {
            if (failMode.get()) {
                throw new IllegalStateException("boom");
            }
            response.text("recovered");
        });

        try {
            server.start();

            HttpResponse<String> first = sendRequest(server.port(), "/unstable");
            HttpResponse<String> second = sendRequest(server.port(), "/unstable");
            HttpResponse<String> rejected = sendRequest(server.port(), "/unstable");

            assertEquals(500, first.statusCode());
            assertEquals(500, second.statusCode());
            assertEquals(503, rejected.statusCode());
            assertEquals("circuit_open", rejected.headers().firstValue("X-Disruptor-Rejected-Reason").orElseThrow());
            assertTrue(Long.parseLong(rejected.headers().firstValue("Retry-After").orElseThrow()) >= 1L);

            HttpResponse<String> metricsResponse = sendRequest(server.port(), "/metrics");
            assertTrue(
                readMetricValue(metricsResponse.body(), "netty_disruptor_admission_rejections_total{reason=\"circuit_open\"}") >= 1L
            );
            assertEquals(1L, readMetricValue(metricsResponse.body(), "netty_disruptor_circuit_breaker_open"));

            failMode.set(false);
            TimeUnit.MILLISECONDS.sleep(650);

            HttpResponse<String> recovered = sendRequest(server.port(), "/unstable");
            assertEquals(200, recovered.statusCode());
            assertEquals("recovered", recovered.body());
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldServeAsyncRoutesThroughDisruptorWithoutBlockingWorkers() throws Exception {
        int port = randomPort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port, 4, 32)
            .requestTimeout(2, TimeUnit.SECONDS);
        int concurrency = 6;
        CountDownLatch startedLatch = new CountDownLatch(concurrency);
        CountDownLatch releaseLatch = new CountDownLatch(1);
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxInFlight = new AtomicInteger();
        ExecutorService handlerExecutor = Executors.newFixedThreadPool(concurrency);

        server.asyncRouter().get("/async/slow", request -> CompletableFuture.supplyAsync(() -> {
            int current = inFlight.incrementAndGet();
            maxInFlight.accumulateAndGet(current, Math::max);
            startedLatch.countDown();
            try {
                if (!releaseLatch.await(2, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting for async release");
                }
                return new com.example.vertxdemo01.miniweb.HttpResponse()
                    .header("Server", "NettyDisruptorMiniWebServer/1.0")
                    .text("done");
            } catch (InterruptedException interruptedException) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(interruptedException);
            } finally {
                inFlight.decrementAndGet();
            }
        }, handlerExecutor));

        try {
            server.start();

            ExecutorService clientExecutor = Executors.newFixedThreadPool(concurrency);
            try {
                List<CompletableFuture<HttpResponse<String>>> futures = new ArrayList<>();
                for (int index = 0; index < concurrency; index++) {
                    futures.add(CompletableFuture.supplyAsync(() -> sendRequest(server.port(), "/async/slow"), clientExecutor));
                }

                assertTrue(startedLatch.await(2, TimeUnit.SECONDS), "请求没有进入异步处理阶段");
                releaseLatch.countDown();

                for (CompletableFuture<HttpResponse<String>> future : futures) {
                    HttpResponse<String> response = future.get(3, TimeUnit.SECONDS);
                    assertEquals(200, response.statusCode());
                    assertEquals("done", response.body());
                    assertEquals(
                        "admission>route>business>async_wait>after>write",
                        response.headers().firstValue("X-Disruptor-Stages").orElseThrow()
                    );
                    assertTrue(
                        response.headers().firstValue("X-Disruptor-Stage-Elapsed-Micros").orElseThrow().contains("async_wait=")
                    );
                }
            } finally {
                clientExecutor.shutdownNow();
            }

            assertTrue(maxInFlight.get() >= 2, "NettyDisruptor 异步路由没有体现出并发等待异步结果的能力");
        } finally {
            releaseLatch.countDown();
            handlerExecutor.shutdownNow();
            server.stop();
        }
    }

    @Test
    void shouldReturnGatewayTimeoutWhenAsyncRouteExceedsConfiguredTimeout() throws Exception {
        int port = randomPort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port, 4, 16)
            .requestTimeout(100, TimeUnit.MILLISECONDS);
        server.asyncRouter().get("/timeout", request -> CompletableFuture.supplyAsync(
            () -> new com.example.vertxdemo01.miniweb.HttpResponse().text("late"),
            CompletableFuture.delayedExecutor(300, TimeUnit.MILLISECONDS)
        ));

        try {
            server.start();

            HttpResponse<String> response = sendRequest(server.port(), "/timeout");
            assertEquals(504, response.statusCode());
            assertEquals("true", response.headers().firstValue("X-Disruptor-Timeout").orElseThrow());
            assertEquals(
                "admission>route>business>async_wait>after>write",
                response.headers().firstValue("X-Disruptor-Stages").orElseThrow()
            );
            assertTrue(response.body().contains("Request timed out"));

            HttpResponse<String> metricsResponse = sendRequest(server.port(), "/metrics");
            assertTrue(readMetricValue(metricsResponse.body(), "netty_disruptor_requests_timed_out_total") >= 1L);
            assertTrue(readMetricValue(metricsResponse.body(), "netty_disruptor_stage_duration_count{stage=\"async_wait\"}") >= 1L);
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldPauseChannelReadsWhenBackpressureTriggersRejection() throws Exception {
        int port = randomPort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port, 4, 16)
            .maxInFlightRequests(1)
            .backpressureCooldown(50, TimeUnit.MILLISECONDS);
        CountDownLatch startedLatch = new CountDownLatch(1);
        CountDownLatch releaseLatch = new CountDownLatch(1);
        ExecutorService handlerExecutor = Executors.newSingleThreadExecutor();

        server.asyncRouter().get("/backpressure", request -> CompletableFuture.supplyAsync(() -> {
            startedLatch.countDown();
            try {
                if (!releaseLatch.await(2, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting to release async backpressure request");
                }
                return new com.example.vertxdemo01.miniweb.HttpResponse().text("ok");
            } catch (InterruptedException interruptedException) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(interruptedException);
            }
        }, handlerExecutor));

        try {
            server.start();

            ExecutorService executor = Executors.newFixedThreadPool(2);
            try {
                CompletableFuture<HttpResponse<String>> first = CompletableFuture.supplyAsync(
                    () -> sendRequest(server.port(), "/backpressure"),
                    executor
                );
                assertTrue(startedLatch.await(2, TimeUnit.SECONDS), "首个请求没有进入异步处理阶段");

                HttpResponse<String> rejected = sendRequest(server.port(), "/backpressure");
                assertEquals(503, rejected.statusCode());
                assertEquals(
                    "admission_limit",
                    rejected.headers().firstValue("X-Disruptor-Rejected-Reason").orElseThrow()
                );

                waitUntil(() -> {
                    HttpResponse<String> metricsSnapshot = sendRequest(server.port(), "/metrics");
                    return readMetricValue(metricsSnapshot.body(), "netty_disruptor_backpressure_read_paused_total") >= 1L
                        && readMetricValue(metricsSnapshot.body(), "netty_disruptor_backpressure_read_resumed_total") >= 1L;
                }, 1_000, "Netty 背压暂停/恢复指标没有按预期更新");

                releaseLatch.countDown();
                assertEquals(200, first.get(3, TimeUnit.SECONDS).statusCode());
            } finally {
                executor.shutdownNow();
            }
        } finally {
            releaseLatch.countDown();
            handlerExecutor.shutdownNow();
            server.stop();
        }
    }

    @Test
    void shouldStreamChunkedResponseIncrementallyFromAsyncRoute() throws Exception {
        int port = randomPort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port, 4, 16);
        server.asyncRouter().get("/stream", request -> CompletableFuture.completedFuture(
            new StreamingHttpResponse(writer -> writer.write("chunk-1\n")
                .thenCompose(ignored -> delayedFuture(150))
                .thenCompose(ignored -> writer.write("chunk-2\n")))
                .header("Server", "NettyDisruptorMiniWebServer/1.0")
                .header("Content-Type", "text/plain; charset=UTF-8")
        ));

        try {
            server.start();

            try (Socket socket = new Socket("127.0.0.1", server.port())) {
                socket.setSoTimeout(3_000);
                InputStream input = new BufferedInputStream(socket.getInputStream());
                OutputStream output = new BufferedOutputStream(socket.getOutputStream());

                writeRawRequest(output,
                    "GET /stream HTTP/1.1\r\n" +
                        "Host: localhost\r\n" +
                        "Connection: close\r\n" +
                        "\r\n");

                String headerText = readHeaders(input);
                assertTrue(headerText.startsWith("HTTP/1.1 200"));
                assertTrue(headerText.toLowerCase().contains("transfer-encoding: chunked"));
                assertTrue(headerText.toLowerCase().contains("x-disruptor-streaming: true"));
                assertEquals("chunk-1\n", readChunk(input));
                assertEquals("chunk-2\n", readChunk(input));
                assertEquals("", readChunk(input));
            }
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldExecuteFiltersAndInterceptorsAroundDisruptorHandler() throws Exception {
        int port = randomPort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port, 4, 16);
        server.addInterceptor("/chain/*", new MiniInterceptor() {
            @Override
            public boolean preHandle(com.example.vertxdemo01.miniweb.HttpRequest request,
                                     com.example.vertxdemo01.miniweb.HttpResponse response) {
                response.addHeader("X-Trace", "interceptor-pre");
                return true;
            }

            @Override
            public void postHandle(com.example.vertxdemo01.miniweb.HttpRequest request,
                                   com.example.vertxdemo01.miniweb.HttpResponse response) {
                response.addHeader("X-Trace", "interceptor-post");
            }

            @Override
            public void afterCompletion(com.example.vertxdemo01.miniweb.HttpRequest request,
                                        com.example.vertxdemo01.miniweb.HttpResponse response,
                                        Throwable failure) {
                response.addHeader("X-Trace", "interceptor-after");
            }
        });
        server.addFilter("/chain/*", (request, response, chain) -> {
            response.addHeader("X-Trace", "filter-before");
            chain.doFilter(request, response);
            response.addHeader("X-Trace", "filter-after");
        });
        server.router().get("/chain/demo", (request, response) -> {
            response.addHeader("X-Trace", "handler");
            response.text("ok");
        });

        try {
            server.start();

            HttpResponse<String> response = sendRequest(server.port(), "/chain/demo");
            assertEquals(200, response.statusCode());
            assertEquals("ok", response.body());
            assertIterableEquals(
                List.of(
                    "interceptor-pre",
                    "filter-before",
                    "handler",
                    "filter-after",
                    "interceptor-post",
                    "interceptor-after"
                ),
                response.headers().allValues("X-Trace")
            );
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldAllowInterceptorToShortCircuitHandlerExecution() throws Exception {
        int port = randomPort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port, 4, 16);
        AtomicInteger handlerInvocations = new AtomicInteger();
        server.addInterceptor("/guard/*", new MiniInterceptor() {
            @Override
            public boolean preHandle(com.example.vertxdemo01.miniweb.HttpRequest request,
                                     com.example.vertxdemo01.miniweb.HttpResponse response) {
                response.status(401, "Unauthorized").text("blocked");
                return false;
            }
        });
        server.router().get("/guard/secret", (request, response) -> {
            handlerInvocations.incrementAndGet();
            response.text("secret");
        });

        try {
            server.start();

            HttpResponse<String> response = sendRequest(server.port(), "/guard/secret");
            assertEquals(401, response.statusCode());
            assertEquals("blocked", response.body());
            assertEquals(0, handlerInvocations.get());
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldKeepConnectionAliveAcrossSequentialRequests() throws Exception {
        int port = randomPort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port, 4, 16);
        AtomicInteger requestCounter = new AtomicInteger();
        server.router().get("/keep-alive", (request, response) -> response.text("pong-" + requestCounter.incrementAndGet()));

        try {
            server.start();

            try (Socket socket = new Socket("127.0.0.1", server.port())) {
                socket.setSoTimeout(3_000);
                InputStream input = new BufferedInputStream(socket.getInputStream());
                OutputStream output = new BufferedOutputStream(socket.getOutputStream());

                writeRawRequest(output,
                    "GET /keep-alive HTTP/1.1\r\n" +
                        "Host: localhost\r\n" +
                        "Connection: keep-alive\r\n" +
                        "\r\n");
                RawHttpResponse first = readRawResponse(input);
                assertTrue(first.statusLine().startsWith("HTTP/1.1 200"));
                assertEquals("pong-1", first.body());
                assertFalse(isConnectionClose(first.headers()), "首个响应不应该关闭连接");

                writeRawRequest(output,
                    "GET /keep-alive HTTP/1.1\r\n" +
                        "Host: localhost\r\n" +
                        "Connection: close\r\n" +
                        "\r\n");
                RawHttpResponse second = readRawResponse(input);
                assertTrue(second.statusLine().startsWith("HTTP/1.1 200"));
                assertEquals("pong-2", second.body());
                assertEquals("close", second.header("connection"));
                assertEquals(-1, input.read(), "第二个响应要求关闭连接后，服务端应该断开 socket");
            }
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldDispatchSeveralRequestsThroughDisruptorWorkers() throws Exception {
        int port = randomPort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port, 8, 64);
        int concurrency = 6;
        CountDownLatch startedLatch = new CountDownLatch(concurrency);
        CountDownLatch releaseLatch = new CountDownLatch(1);
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxInFlight = new AtomicInteger();

        server.router().get("/slow", (request, response) -> {
            int current = inFlight.incrementAndGet();
            maxInFlight.accumulateAndGet(current, Math::max);
            startedLatch.countDown();
            try {
                if (!releaseLatch.await(2, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting for concurrent release");
                }
                response.text("done");
            } finally {
                inFlight.decrementAndGet();
            }
        });

        try {
            server.start();

            ExecutorService executor = Executors.newFixedThreadPool(concurrency);
            try {
                List<CompletableFuture<HttpResponse<String>>> futures = new ArrayList<>();
                for (int index = 0; index < concurrency; index++) {
                    futures.add(CompletableFuture.supplyAsync(() -> sendRequest(server.port(), "/slow"), executor));
                }

                assertTrue(startedLatch.await(2, TimeUnit.SECONDS), "请求没有并发进入 Disruptor 处理阶段");
                releaseLatch.countDown();

                for (CompletableFuture<HttpResponse<String>> future : futures) {
                    HttpResponse<String> response = future.get(3, TimeUnit.SECONDS);
                    assertEquals(200, response.statusCode());
                    assertEquals("done", response.body());
                    assertEquals(
                        "admission>route>business>after>write",
                        response.headers().firstValue("X-Disruptor-Stages").orElseThrow()
                    );
                }
            } finally {
                executor.shutdownNow();
            }

            assertTrue(maxInFlight.get() >= 2, "NettyDisruptor 容器没有体现出并发处理能力");
        } finally {
            releaseLatch.countDown();
            server.stop();
        }
    }

    @Test
    void shouldReturn503WhenRingBufferIsFull() throws Exception {
        int port = randomPort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port, 1, 2);
        CountDownLatch startedLatch = new CountDownLatch(1);
        CountDownLatch releaseLatch = new CountDownLatch(1);

        server.router().get("/overload", (request, response) -> {
            startedLatch.countDown();
            if (!releaseLatch.await(2, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting to release overload test request");
            }
            response.text("ok");
        });

        try {
            server.start();

            ExecutorService executor = Executors.newFixedThreadPool(3);
            try {
                CompletableFuture<HttpResponse<String>> first = CompletableFuture.supplyAsync(
                    () -> sendRequest(server.port(), "/overload"),
                    executor
                );
                assertTrue(startedLatch.await(2, TimeUnit.SECONDS), "首个请求没有进入业务处理阶段");

                List<CompletableFuture<HttpResponse<String>>> queuedRequests = new ArrayList<>();
                for (int index = 0; index < 8; index++) {
                    queuedRequests.add(CompletableFuture.supplyAsync(
                        () -> sendRequest(server.port(), "/overload"),
                        executor
                    ));
                }

                TimeUnit.MILLISECONDS.sleep(200);
                releaseLatch.countDown();

                List<Integer> statusCodes = new ArrayList<>();
                statusCodes.add(first.get(3, TimeUnit.SECONDS).statusCode());
                for (CompletableFuture<HttpResponse<String>> queuedRequest : queuedRequests) {
                    HttpResponse<String> response = queuedRequest.get(3, TimeUnit.SECONDS);
                    statusCodes.add(response.statusCode());
                    if (response.statusCode() == 503) {
                        assertEquals(
                            "ring_buffer_full",
                            response.headers().firstValue("X-Disruptor-Rejected-Reason").orElseThrow()
                        );
                    }
                }
                long okCount = statusCodes.stream().filter(code -> code == 200).count();
                long unavailableCount = statusCodes.stream().filter(code -> code == 503).count();

                assertTrue(okCount >= 2, "至少应该有两个请求进入正常处理链路");
                assertTrue(unavailableCount >= 1, "RingBuffer 满载时应该至少拒绝一个请求");
            } finally {
                executor.shutdownNow();
            }
        } finally {
            releaseLatch.countDown();
            server.stop();
        }
    }

    private CompletableFuture<Void> delayedFuture(long delayMillis) {
        return CompletableFuture.runAsync(() -> {
        }, CompletableFuture.delayedExecutor(delayMillis, TimeUnit.MILLISECONDS));
    }

    private HttpResponse<String> sendRequest(int port, String path) {
        try {
            return HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .build()
                .send(
                    HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + port + path))
                        .timeout(Duration.ofSeconds(3))
                        .GET()
                        .build(),
                    HttpResponse.BodyHandlers.ofString()
                );
        } catch (IOException | InterruptedException exception) {
            throw new RuntimeException(exception);
        }
    }

    private void writeRawRequest(OutputStream output, String rawRequest) throws IOException {
        output.write(rawRequest.getBytes(StandardCharsets.UTF_8));
        output.flush();
    }

    private RawHttpResponse readRawResponse(InputStream input) throws IOException {
        String headerText = readHeaders(input);
        String[] headerLines = headerText.split("\\r\\n");
        String statusLine = headerLines[0];
        Map<String, String> headers = new LinkedHashMap<>();
        for (int index = 1; index < headerLines.length; index++) {
            String headerLine = headerLines[index];
            if (headerLine.isBlank()) {
                continue;
            }
            int separatorIndex = headerLine.indexOf(':');
            String name = headerLine.substring(0, separatorIndex).trim().toLowerCase();
            String value = headerLine.substring(separatorIndex + 1).trim();
            headers.put(name, value);
        }

        int contentLength = Integer.parseInt(headers.getOrDefault("content-length", "0"));
        byte[] bodyBytes = input.readNBytes(contentLength);
        return new RawHttpResponse(statusLine, headers, new String(bodyBytes, StandardCharsets.UTF_8));
    }

    private String readHeaders(InputStream input) throws IOException {
        StringBuilder builder = new StringBuilder();
        int matched = 0;
        while (true) {
            int current = input.read();
            if (current == -1) {
                throw new IOException("Unexpected end of stream while reading response headers");
            }
            builder.append((char) current);
            if ((matched == 0 && current == '\r')
                || (matched == 1 && current == '\n')
                || (matched == 2 && current == '\r')
                || (matched == 3 && current == '\n')) {
                matched++;
                if (matched == 4) {
                    return builder.substring(0, builder.length() - 4);
                }
            } else {
                matched = current == '\r' ? 1 : 0;
            }
        }
    }

    private String readChunk(InputStream input) throws IOException {
        String sizeLine = readAsciiLine(input);
        int size = Integer.parseInt(sizeLine.trim(), 16);
        if (size == 0) {
            assertEquals("", readAsciiLine(input));
            return "";
        }
        byte[] data = input.readNBytes(size);
        assertEquals(size, data.length);
        assertEquals("", readAsciiLine(input));
        return new String(data, StandardCharsets.UTF_8);
    }

    private String readAsciiLine(InputStream input) throws IOException {
        StringBuilder builder = new StringBuilder();
        while (true) {
            int current = input.read();
            if (current == -1) {
                throw new IOException("Unexpected end of stream while reading line");
            }
            if (current == '\r') {
                int next = input.read();
                if (next != '\n') {
                    throw new IOException("Invalid CRLF sequence");
                }
                return builder.toString();
            }
            builder.append((char) current);
        }
    }

    private boolean isConnectionClose(Map<String, String> headers) {
        return "close".equalsIgnoreCase(headers.getOrDefault("connection", ""));
    }

    private void waitUntil(BooleanSupplier condition, long timeoutMillis, String message) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        while (System.nanoTime() < deadlineNanos) {
            if (condition.getAsBoolean()) {
                return;
            }
            TimeUnit.MILLISECONDS.sleep(20);
        }
        assertTrue(condition.getAsBoolean(), message);
    }

    private long readMetricValue(String metricsBody, String metricName) {
        return metricsBody.lines()
            .filter(line -> line.startsWith(metricName + " "))
            .findFirst()
            .map(line -> Long.parseLong(line.substring(metricName.length() + 1).trim()))
            .orElseThrow(() -> new IllegalArgumentException("Metric not found: " + metricName));
    }

    private int randomPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private record RawHttpResponse(String statusLine, Map<String, String> headers, String body) {

        private String header(String name) {
            return headers.get(name);
        }
    }
}
