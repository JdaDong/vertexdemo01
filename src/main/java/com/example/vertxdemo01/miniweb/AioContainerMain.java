package com.example.vertxdemo01.miniweb;

public final class AioContainerMain {

    private AioContainerMain() {
    }

    public static void main(String[] args) throws Exception {
        int port = resolvePort();
        AioMiniWebServer server = new AioMiniWebServer(port);

        server.router()
            .get("/", (request, response) -> response.text("Hello from AioMiniWebServer"))
            .get("/health", (request, response) -> response.json("{\"status\":\"UP\",\"mode\":\"AIO\"}"))
            .get("/api/*", (request, response) -> response.text("path=" + request.path()))
            .post("/echo", (request, response) -> response.text(request.body()));

        server.start();
        System.out.printf("AIO mini web container started on http://localhost:%d/%n", server.port());

        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "aio-mini-web-server-shutdown"));
    }

    private static int resolvePort() {
        String rawPort = System.getProperty("mini.aio.port", System.getenv().getOrDefault("MINI_AIO_PORT", "9696"));
        return Integer.parseInt(rawPort);
    }
}
