package com.example.vertxdemo01.miniweb;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.reactivex.rxjava3.core.Single;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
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

class RxMiniWebServerTest {

    @Test
    void shouldServeRxRouteAndDelayedResponse() throws Exception {
        int port = randomPort();
        RxMiniWebServer server = new RxMiniWebServer(port);
        server.router()
            .post("/rx/*", request -> Single.fromSupplier(() -> new com.example.vertxdemo01.miniweb.HttpResponse().text(
                request.path() + "|" + request.parameter("source") + "|" + request.parameter("name")
            )))
            .get("/delay", request -> Single.timer(100, TimeUnit.MILLISECONDS)
                .map(ignored -> new com.example.vertxdemo01.miniweb.HttpResponse().text("delay:" + request.parameter("value"))));

        try {
            server.start();

            HttpResponse<String> postResponse = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + server.port() + "/rx/orders?source=query"))
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .timeout(Duration.ofSeconds(3))
                    .POST(HttpRequest.BodyPublishers.ofString("name=alice"))
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );
            HttpResponse<String> delayResponse = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + server.port() + "/delay?value=ok"))
                    .timeout(Duration.ofSeconds(3))
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );

            assertEquals(200, postResponse.statusCode());
            assertEquals("/rx/orders|query|alice", postResponse.body());
            assertEquals(200, delayResponse.statusCode());
            assertEquals("delay:ok", delayResponse.body());
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldHandleSeveralRxRequestsConcurrently() throws Exception {
        int port = randomPort();
        RxMiniWebServer server = new RxMiniWebServer(port, 16);
        int concurrency = 6;
        CountDownLatch startedLatch = new CountDownLatch(concurrency);
        CountDownLatch releaseLatch = new CountDownLatch(1);
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger maxInFlight = new AtomicInteger();

        server.router().get("/slow", request -> Single.fromCallable(() -> {
            int current = inFlight.incrementAndGet();
            maxInFlight.accumulateAndGet(current, Math::max);
            startedLatch.countDown();
            try {
                if (!releaseLatch.await(2, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting for concurrent release");
                }
                return new com.example.vertxdemo01.miniweb.HttpResponse().text("done");
            } finally {
                inFlight.decrementAndGet();
            }
        }));

        try {
            server.start();

            ExecutorService executor = Executors.newFixedThreadPool(concurrency);
            try {
                List<CompletableFuture<HttpResponse<String>>> futures = new ArrayList<>();
                for (int index = 0; index < concurrency; index++) {
                    futures.add(CompletableFuture.supplyAsync(() -> sendRequest(server.port(), "/slow"), executor));
                }

                assertTrue(startedLatch.await(2, TimeUnit.SECONDS), "请求没有并发进入 RxJava 容器处理阶段");
                releaseLatch.countDown();

                for (CompletableFuture<HttpResponse<String>> future : futures) {
                    HttpResponse<String> response = future.get(3, TimeUnit.SECONDS);
                    assertEquals(200, response.statusCode());
                    assertEquals("done", response.body());
                }
            } finally {
                executor.shutdownNow();
            }

            assertTrue(maxInFlight.get() >= 2, "RxJava 容器没有体现出并发处理能力");
        } finally {
            releaseLatch.countDown();
            server.stop();
        }
    }

    private HttpResponse<String> sendRequest(int port, String path) {
        try {
            return HttpClient.newHttpClient().send(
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

    private int randomPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
