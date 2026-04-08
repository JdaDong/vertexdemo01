package com.example.vertxdemo01.miniweb;

import static org.junit.jupiter.api.Assertions.assertEquals;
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
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class AsyncMiniWebServerTest {

    @Test
    void shouldServeAsyncRouteWithPrefixPattern() throws Exception {
        int port = randomPort();
        AsyncMiniWebServer server = new AsyncMiniWebServer(port);
        server.router().get("/api/*", request -> CompletableFuture.completedFuture(
            new com.example.vertxdemo01.miniweb.HttpResponse().header("Server", "AsyncMiniWebServer/1.0").text("async:" + request.path())
        ));

        try {
            server.start();

            HttpResponse<String> response = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .build()
                .send(
                    HttpRequest.newBuilder()
                        .uri(URI.create("http://localhost:" + server.port() + "/api/users/42"))
                        .timeout(Duration.ofSeconds(3))
                        .GET()
                        .build(),
                    HttpResponse.BodyHandlers.ofString()
                );

            assertEquals(200, response.statusCode());
            assertEquals("async:/api/users/42", response.body());
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldWaitForAsyncCompletionWithoutBlockingRequestAcceptance() throws Exception {
        int port = randomPort();
        AsyncMiniWebServer server = new AsyncMiniWebServer(port);
        int concurrency = 6;
        CountDownLatch startedLatch = new CountDownLatch(concurrency);
        CountDownLatch releaseLatch = new CountDownLatch(1);
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxInFlight = new AtomicInteger();
        ExecutorService handlerExecutor = Executors.newFixedThreadPool(concurrency);

        server.router().get("/async/slow", request -> CompletableFuture.supplyAsync(() -> {
            int current = inFlight.incrementAndGet();
            maxInFlight.accumulateAndGet(current, Math::max);
            startedLatch.countDown();
            try {
                if (!releaseLatch.await(2, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting for async release");
                }
                return new com.example.vertxdemo01.miniweb.HttpResponse().header("Server", "AsyncMiniWebServer/1.0").text("done");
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
                for (int i = 0; i < concurrency; i++) {
                    futures.add(CompletableFuture.supplyAsync(() -> sendRequest(server.port(), "/async/slow"), clientExecutor));
                }

                assertTrue(startedLatch.await(2, TimeUnit.SECONDS), "请求没有进入异步处理阶段");
                releaseLatch.countDown();

                for (CompletableFuture<HttpResponse<String>> future : futures) {
                    HttpResponse<String> response = future.get(3, TimeUnit.SECONDS);
                    assertEquals(200, response.statusCode());
                    assertEquals("done", response.body());
                }
            } finally {
                clientExecutor.shutdownNow();
            }

            assertTrue(maxInFlight.get() >= 2, "异步容器没有体现出并发等待异步结果的能力");
        } finally {
            releaseLatch.countDown();
            handlerExecutor.shutdownNow();
            server.stop();
        }
    }

    @Test
    void shouldReturnGatewayTimeoutWhenAsyncRouteExceedsConfiguredTimeout() throws Exception {
        int port = randomPort();
        AsyncMiniWebServer server = new AsyncMiniWebServer(port)
            .requestTimeout(100, TimeUnit.MILLISECONDS);
        server.router().get("/timeout", request -> CompletableFuture.supplyAsync(
            () -> new com.example.vertxdemo01.miniweb.HttpResponse().text("late"),
            CompletableFuture.delayedExecutor(300, TimeUnit.MILLISECONDS)
        ));

        try {
            server.start();

            HttpResponse<String> response = sendRequest(server.port(), "/timeout");
            assertEquals(504, response.statusCode());
            assertEquals("true", response.headers().firstValue("X-Async-Timeout").orElseThrow());
            assertTrue(response.body().contains("Request timed out"));
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldRejectRequestWhenBackpressureLimitExceeded() throws Exception {
        int port = randomPort();
        AsyncMiniWebServer server = new AsyncMiniWebServer(port)
            .maxInFlightRequests(1);
        CountDownLatch startedLatch = new CountDownLatch(1);
        CountDownLatch releaseLatch = new CountDownLatch(1);

        server.router().get("/backpressure", request -> CompletableFuture.supplyAsync(() -> {
            startedLatch.countDown();
            try {
                if (!releaseLatch.await(2, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting to release backpressure request");
                }
                return new com.example.vertxdemo01.miniweb.HttpResponse().text("ok");
            } catch (InterruptedException interruptedException) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(interruptedException);
            }
        }));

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
                assertTrue(rejected.body().contains("Backpressure limit exceeded"));
                assertEquals("backpressure_limit", rejected.headers().firstValue("X-Async-Rejected-Reason").orElseThrow());

                releaseLatch.countDown();
                assertEquals(200, first.get(3, TimeUnit.SECONDS).statusCode());
            } finally {
                executor.shutdownNow();
            }
        } finally {
            releaseLatch.countDown();
            server.stop();
        }
    }

    @Test
    void shouldStreamChunkedResponseIncrementally() throws Exception {
        int port = randomPort();
        AsyncMiniWebServer server = new AsyncMiniWebServer(port);
        server.router().get("/stream", request -> CompletableFuture.completedFuture(
            new StreamingHttpResponse(writer -> writer.write("chunk-1\n")
                .thenCompose(ignored -> delayedFuture(150))
                .thenCompose(ignored -> writer.write("chunk-2\n")))
                .header("Server", "AsyncMiniWebServer/1.0")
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
                assertEquals("chunk-1\n", readChunk(input));
                assertEquals("chunk-2\n", readChunk(input));
                assertEquals("", readChunk(input));
            }
        } finally {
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

    private int randomPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
