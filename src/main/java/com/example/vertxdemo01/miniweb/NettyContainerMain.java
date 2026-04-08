package com.example.vertxdemo01.miniweb;

public final class NettyContainerMain {

    private NettyContainerMain() {
    }

    public static void main(String[] args) throws Exception {
        int port = resolvePort();
        NettyMiniWebServer server = new NettyMiniWebServer(port);

        server.router()
            .get("/", (request, response) -> response.text("Hello from NettyMiniWebServer"))
            .get("/health", (request, response) -> response.json("{\"status\":\"UP\",\"mode\":\"NETTY\"}"))
            .get("/api/users/*", (request, response) -> response.json("{\"path\":\"" + request.path() + "\"}"))
            .post("/echo", (request, response) -> response.text(request.body()));

        server.start();
        System.out.printf("Netty mini web container started on http://localhost:%d/%n", server.port());

        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "netty-mini-web-server-shutdown"));
    }

    private static int resolvePort() {
        String rawPort = System.getProperty("mini.netty.port", System.getenv().getOrDefault("MINI_NETTY_PORT", "9797"));
        return Integer.parseInt(rawPort);
    }
}
