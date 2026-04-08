package com.example.vertxdemo01.miniweb;

public final class MiniContainerMain {

    private MiniContainerMain() {
    }

    public static void main(String[] args) throws Exception {
        int port = resolvePort();
        MiniWebServer server = new MiniWebServer(port);

        server.router()
            .get("/", (request, response) -> response.text("Hello from MiniWebServer"))
            .get("/health", (request, response) -> response.json("{\"status\":\"UP\"}"))
            .post("/echo", (request, response) -> response.text(request.body()));

        server.start();
        System.out.printf("Mini web container started on http://localhost:%d/%n", server.port());

        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "mini-web-server-shutdown"));
    }

    private static int resolvePort() {
        String rawPort = System.getProperty("mini.port", System.getenv().getOrDefault("MINI_PORT", "9090"));
        return Integer.parseInt(rawPort);
    }
}
