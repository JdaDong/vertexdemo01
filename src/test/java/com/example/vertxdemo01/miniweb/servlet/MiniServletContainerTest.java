package com.example.vertxdemo01.miniweb.servlet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class MiniServletContainerTest {

    @Test
    void shouldServeHttpServletGetAndPost() throws Exception {
        int port = randomPort();
        MiniServletContainer container = new MiniServletContainer(port);

        try {
            container.addFilter("/hello/*", new HelloFilter());
            container.addServlet("/hello/*", new HelloServlet());
            container.start();

            HttpClient client = HttpClient.newHttpClient();
            HttpResponse<String> getResponse = client.send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + port + "/hello?name=CodeBuddy"))
                    .timeout(Duration.ofSeconds(3))
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );

            HttpResponse<String> postResponse = client.send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + port + "/hello"))
                    .timeout(Duration.ofSeconds(3))
                    .POST(HttpRequest.BodyPublishers.ofString("ping"))
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );

            assertEquals(200, getResponse.statusCode());
            assertEquals("Hello, CodeBuddy from HttpServlet", getResponse.body());
            assertEquals("true", getResponse.headers().firstValue("X-Filter-Applied").orElse(null));
            assertEquals("/hello", getResponse.headers().firstValue("X-Servlet-Path").orElse(null));

            assertEquals(200, postResponse.statusCode());
            assertEquals("POST:ping", postResponse.body());
            assertEquals("true", postResponse.headers().firstValue("X-Filter-Applied").orElse(null));
            assertEquals("/hello", postResponse.headers().firstValue("X-Servlet-Path").orElse(null));
        } finally {
            container.stop();
        }
    }

    @Test
    void shouldDelegateMethodControlToHttpServlet() throws Exception {
        int port = randomPort();
        MiniServletContainer container = new MiniServletContainer(port);

        try {
            container.addServlet("/only-get/*", new GetOnlyServlet());
            container.start();

            HttpResponse<String> response = HttpClient.newHttpClient().send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + port + "/only-get"))
                    .timeout(Duration.ofSeconds(3))
                    .POST(HttpRequest.BodyPublishers.ofString("ignored"))
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );

            assertEquals(405, response.statusCode());
        } finally {
            container.stop();
        }
    }

    @Test
    void shouldPreserveSessionAndExposePathInfo() throws Exception {
        int port = randomPort();
        MiniServletContainer container = new MiniServletContainer(port);

        try {
            container.addFilter("/hello/*", new HelloFilter());
            container.addServlet("/hello/*", new HelloServlet());
            container.start();

            HttpClient client = HttpClient.newHttpClient();
            HttpResponse<String> firstResponse = client.send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + port + "/hello/profile?name=CodeBuddy"))
                    .timeout(Duration.ofSeconds(3))
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );

            String setCookieHeader = firstResponse.headers().firstValue("Set-Cookie").orElse(null);
            assertNotNull(setCookieHeader);
            assertTrue(setCookieHeader.contains("JSESSIONID="));
            assertEquals(200, firstResponse.statusCode());
            assertEquals("Hello, CodeBuddy from HttpServlet", firstResponse.body());
            assertEquals("/profile", firstResponse.headers().firstValue("X-Path-Info").orElse(null));
            assertEquals("1", firstResponse.headers().firstValue("X-Session-Visits").orElse(null));

            HttpResponse<String> secondResponse = client.send(
                HttpRequest.newBuilder()
                    .uri(URI.create("http://localhost:" + port + "/hello/profile?name=CodeBuddy"))
                    .timeout(Duration.ofSeconds(3))
                    .header("Cookie", cookiePair(setCookieHeader))
                    .GET()
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            );

            assertEquals(200, secondResponse.statusCode());
            assertEquals("2", secondResponse.headers().firstValue("X-Session-Visits").orElse(null));
            assertEquals("/profile", secondResponse.headers().firstValue("X-Path-Info").orElse(null));
        } finally {
            container.stop();
        }
    }

    private int randomPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private String cookiePair(String setCookieHeader) {
        int separatorIndex = setCookieHeader.indexOf(';');
        if (separatorIndex < 0) {
            return setCookieHeader;
        }
        return setCookieHeader.substring(0, separatorIndex);
    }

    private static final class GetOnlyServlet extends HttpServlet {

        @Override
        protected void doGet(HttpServletRequest request, HttpServletResponse response) throws IOException {
            response.getWriter().write("get-only");
        }
    }
}
