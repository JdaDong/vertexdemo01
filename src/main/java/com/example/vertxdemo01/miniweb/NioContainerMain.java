package com.example.vertxdemo01.miniweb;

public final class NioContainerMain {

    private NioContainerMain() {
    }

    public static void main(String[] args) throws Exception {
        int port = resolvePort();
        NioMiniWebServer server = new NioMiniWebServer(port);

        server.router()
            .get("/", (request, response) -> response.text("Hello from NioMiniWebServer"))
            .get("/health", (request, response) -> response.json("{\"status\":\"UP\",\"mode\":\"NIO\"}"))
            .get("/api/*", (request, response) -> response.text("path=" + request.path()))
            .post("/echo", (request, response) -> response.text(request.body()));

        server.start();
        System.out.printf("NIO mini web container started on http://localhost:%d/%n", server.port());

        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "nio-mini-web-server-shutdown"));
    }

    private static int resolvePort() {
        String rawPort = System.getProperty("mini.nio.port", System.getenv().getOrDefault("MINI_NIO_PORT", "9595"));
        return Integer.parseInt(rawPort);
    }
}
