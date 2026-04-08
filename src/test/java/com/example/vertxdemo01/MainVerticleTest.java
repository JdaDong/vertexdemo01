package com.example.vertxdemo01;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.vertx.core.DeploymentOptions;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.client.WebClient;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import java.io.IOException;
import java.net.ServerSocket;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;

@ExtendWith(VertxExtension.class)
class MainVerticleTest {

    @Test
    void shouldServeHealthEndpoint(Vertx vertx, VertxTestContext testContext) throws IOException {
        int port = randomPort();
        WebClient client = WebClient.create(vertx);

        vertx.deployVerticle(new MainVerticle(), new DeploymentOptions()
                .setConfig(new JsonObject().put("http.port", port)))
            .onSuccess(deploymentId -> client.get(port, "localhost", "/health").send()
                .onSuccess(response -> testContext.verify(() -> {
                    assertEquals(200, response.statusCode());
                    assertEquals("UP", response.bodyAsJsonObject().getString("status"));
                    testContext.completeNow();
                }))
                .onFailure(testContext::failNow))
            .onFailure(testContext::failNow);
    }

    private int randomPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }
}
