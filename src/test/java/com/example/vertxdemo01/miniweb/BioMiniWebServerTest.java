package com.example.vertxdemo01.miniweb;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class BioMiniWebServerTest {

    @Test
    void shouldServeRegisteredRoute() throws Exception {
        int port = randomPort();
        BioMiniWebServer server = new BioMiniWebServer(port);
        server.router().get("/hello", (request, response) -> response.text("world"));

        try {
            server.start();

            HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + server.port() + "/hello"))
                    .timeout(Duration.ofSeconds(3))
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );

            assertEquals(200, response.statusCode());
            assertEquals("world", response.body());
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldParseQueryAndFormBody() throws Exception {
        int port = randomPort();
        BioMiniWebServer server = new BioMiniWebServer(port);
        server.router().post("/form", (request, response) -> response.text(
            request.parameter("source") + ":" + request.parameter("name") + "|" + request.body()
        ));

        try {
            server.start();

            HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + server.port() + "/form?source=query"))
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .timeout(Duration.ofSeconds(3))
                    .POST(HttpRequest.BodyPublishers.ofString("name=alice"))
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );

            assertEquals(200, response.statusCode());
            assertEquals("query:alice|name=alice", response.body());
        } finally {
            server.stop();
        }
    }

    private int randomPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
