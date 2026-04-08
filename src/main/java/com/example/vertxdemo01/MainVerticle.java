package com.example.vertxdemo01;

import io.vertx.core.AbstractVerticle;
import io.vertx.core.Promise;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;

public class MainVerticle extends AbstractVerticle {

    static final int DEFAULT_HTTP_PORT = 8888;

    @Override
    public void start(Promise<Void> startPromise) {
        Router router = Router.router(vertx);

        router.get("/").handler(context -> context.json(new JsonObject()
            .put("message", "Hello from Vert.x!")
            .put("service", "vertxdemo01")));

        router.get("/health").handler(context -> context.json(new JsonObject()
            .put("status", "UP")));

        int port = resolveHttpPort();

        vertx.createHttpServer(new HttpServerOptions().setCompressionSupported(true))
            .requestHandler(router)
            .listen(port)
            .onSuccess(server -> {
                System.out.printf("HTTP server started on http://localhost:%d/%n", server.actualPort());
                startPromise.complete();
            })
            .onFailure(startPromise::fail);
    }

    private int resolveHttpPort() {
        Integer configPort = config().getInteger("http.port");
        if (configPort != null) {
            validatePort(configPort);
            return configPort;
        }

        String systemPropertyPort = System.getProperty("http.port");
        if (systemPropertyPort != null && !systemPropertyPort.isBlank()) {
            return parsePort(systemPropertyPort, "system property http.port");
        }

        String envPort = System.getenv("HTTP_PORT");
        if (envPort != null && !envPort.isBlank()) {
            return parsePort(envPort, "environment variable HTTP_PORT");
        }

        return DEFAULT_HTTP_PORT;
    }

    private int parsePort(String rawPort, String source) {
        try {
            int port = Integer.parseInt(rawPort.trim());
            validatePort(port);
            return port;
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("Invalid port from " + source + ": " + rawPort, exception);
        }
    }

    private void validatePort(int port) {
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("Port out of range: " + port);
        }
    }
}
