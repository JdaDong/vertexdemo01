package com.example.vertxdemo01.miniweb;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

public final class NettyDisruptorContainerMain {

    private NettyDisruptorContainerMain() {
    }

    public static void main(String[] args) throws Exception {
        int port = resolvePort();
        NettyDisruptorMiniWebServer server = new NettyDisruptorMiniWebServer(port)
            .requestTimeout(2, TimeUnit.SECONDS)
            .maxInFlightRequests(256);

        server.router()
            .get("/", (request, response) -> response.text("Hello from NettyDisruptorMiniWebServer"))
            .get("/health", (request, response) -> response.json("{\"status\":\"UP\",\"mode\":\"NETTY_DISRUPTOR\"}"))
            .get("/api/users/*", (request, response) -> response.json("{\"path\":\"" + request.path() + "\"}"))
            .post("/echo", (request, response) -> response.text(request.body()));

        server.asyncRouter()
            .get("/async/slow", request -> CompletableFuture.supplyAsync(
                () -> new HttpResponse().header("Server", "NettyDisruptorMiniWebServer/1.0").text("async:" + request.path()),
                CompletableFuture.delayedExecutor(300, TimeUnit.MILLISECONDS)
            ))
            .get("/stream", request -> CompletableFuture.completedFuture(
                new StreamingHttpResponse(writer -> writer.write("chunk-1\n")
                    .thenCompose(ignored -> CompletableFuture.runAsync(
                        () -> {
                        },
                        CompletableFuture.delayedExecutor(150, TimeUnit.MILLISECONDS)
                    ))
                    .thenCompose(ignored -> writer.write("chunk-2\n")))
                    .header("Server", "NettyDisruptorMiniWebServer/1.0")
                    .header("Content-Type", "text/plain; charset=UTF-8")
            ));

        server.start();
        System.out.printf("Netty + Disruptor mini web container started on http://localhost:%d/%n", server.port());

        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "netty-disruptor-mini-web-server-shutdown"));
    }

    private static int resolvePort() {
        String rawPort = System.getProperty(
            "mini.netty.disruptor.port",
            System.getenv().getOrDefault("MINI_NETTY_DISRUPTOR_PORT", "9897")
        );
        return Integer.parseInt(rawPort);
    }
}
