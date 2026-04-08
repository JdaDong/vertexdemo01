package com.example.vertxdemo01.miniweb;

public final class HighConcurrencyContainerMain {

    private HighConcurrencyContainerMain() {
    }

    public static void main(String[] args) throws Exception {
        int port = resolvePort();
        HighConcurrencyMiniWebServer server = new HighConcurrencyMiniWebServer(port);

        server.router()
            .get("/", (request, response) -> response.text("Hello from HighConcurrencyMiniWebServer"))
            .get("/health", (request, response) -> response.json("{\"status\":\"UP\",\"mode\":\"high-concurrency\"}"))
            .get("/api/*", (request, response) -> response.text("path=" + request.path()))
            .post("/echo", (request, response) -> response.text(request.body()));

        server.start();
        System.out.printf("High concurrency mini web container started on http://localhost:%d/%n", server.port());

        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "high-concurrency-mini-web-server-shutdown"));
    }

    private static int resolvePort() {
        String rawPort = System.getProperty("mini.high.port", System.getenv().getOrDefault("MINI_HIGH_PORT", "9292"));
        return Integer.parseInt(rawPort);
    }
}
