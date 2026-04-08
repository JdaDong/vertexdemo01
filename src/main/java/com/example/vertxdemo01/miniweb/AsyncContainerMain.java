package com.example.vertxdemo01.miniweb;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public final class AsyncContainerMain {

    private AsyncContainerMain() {
    }

    public static void main(String[] args) throws Exception {
        int port = resolvePort();
        AsyncMiniWebServer server = new AsyncMiniWebServer(port)
            .requestTimeout(2, TimeUnit.SECONDS)
            .maxInFlightRequests(256);

        server.router()
            .get("/", request -> CompletableFuture.completedFuture(
                new HttpResponse().header("Server", "AsyncMiniWebServer/1.0").text("Hello from AsyncMiniWebServer")
            ))
            .get("/health", request -> CompletableFuture.completedFuture(
                new HttpResponse().header("Server", "AsyncMiniWebServer/1.0").json("{\"status\":\"UP\",\"mode\":\"async\"}")
            ))
            .get("/async/slow", request -> CompletableFuture.supplyAsync(
                () -> new HttpResponse()
                    .header("Server", "AsyncMiniWebServer/1.0")
                    .text("async delay=" + request.parameter("delay")),
                CompletableFuture.delayedExecutor(resolveDelay(request), TimeUnit.MILLISECONDS)
            ))
            .get("/stream", request -> CompletableFuture.completedFuture(
                new StreamingHttpResponse(writer -> writer.write("chunk-1\n")
                    .thenCompose(ignored -> delayedFuture(resolveDelay(request)))
                    .thenCompose(ignored -> writer.write("chunk-2\n")))
                    .header("Server", "AsyncMiniWebServer/1.0")
                    .header("Content-Type", "text/plain; charset=UTF-8")
            ))
            .post("/echo", request -> CompletableFuture.completedFuture(
                new HttpResponse().header("Server", "AsyncMiniWebServer/1.0").text(request.body())
            ));

        server.start();
        System.out.printf("Async mini web container started on http://localhost:%d/%n", server.port());

        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "async-mini-web-server-shutdown"));
    }

    private static CompletableFuture<Void> delayedFuture(long delayMillis) {
        return CompletableFuture.runAsync(() -> {
        }, CompletableFuture.delayedExecutor(delayMillis, TimeUnit.MILLISECONDS));
    }

    private static long resolveDelay(HttpRequest request) {
        String rawDelay = request.parameter("delay");
        if (rawDelay == null || rawDelay.isBlank()) {
            return 200L;
        }
        return Long.parseLong(rawDelay);
    }

    private static int resolvePort() {
        String rawPort = System.getProperty("mini.async.port", System.getenv().getOrDefault("MINI_ASYNC_PORT", "9393"));
        return Integer.parseInt(rawPort);
    }
}
