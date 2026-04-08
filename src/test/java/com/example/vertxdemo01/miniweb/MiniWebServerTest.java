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

class MiniWebServerTest {

    @Test
    void shouldServeRegisteredRoute() throws Exception {
        int port = randomPort();
        MiniWebServer server = new MiniWebServer(port);
        server.router().get("/hello", (request, response) -> response.text("world"));

        try {
            server.start();

            HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + port + "/hello"))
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
    void shouldMatchPrefixRoutePattern() throws Exception {
        int port = randomPort();
        MiniWebServer server = new MiniWebServer(port);
        server.router().get("/api/*", (request, response) -> response.text("matched:" + request.path()));

        try {
            server.start();

            HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + port + "/api/users/42"))
                    .timeout(Duration.ofSeconds(3))
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );

            assertEquals(200, response.statusCode());
            assertEquals("matched:/api/users/42", response.body());
        } finally {
            server.stop();
        }
    }

    @Test
    void shouldReturn404ForMissingRoute() throws Exception {
        int port = randomPort();
        MiniWebServer server = new MiniWebServer(port);

        try {
            server.start();

            HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + port + "/missing"))
                    .timeout(Duration.ofSeconds(3))
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );

            assertEquals(404, response.statusCode());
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
