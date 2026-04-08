package com.example.vertxdemo01.miniweb;

public final class BioContainerMain {

    private BioContainerMain() {
    }

    public static void main(String[] args) throws Exception {
        int port = resolvePort();
        BioMiniWebServer server = new BioMiniWebServer(port);

        server.router()
            .get("/", (request, response) -> response.text("Hello from BioMiniWebServer"))
            .get("/health", (request, response) -> response.json("{\"status\":\"UP\",\"mode\":\"BIO\"}"))
            .post("/echo", (request, response) -> response.text(request.body()));

        server.start();
        System.out.printf("BIO mini web container started on http://localhost:%d/%n", server.port());

        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "bio-mini-web-server-shutdown"));
    }

    private static int resolvePort() {
        String rawPort = System.getProperty("mini.bio.port", System.getenv().getOrDefault("MINI_BIO_PORT", "9494"));
        return Integer.parseInt(rawPort);
    }
}
