package com.example.vertxdemo01;

import io.vertx.core.Vertx;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public final class Main {

    private Main() {
    }

    public static void main(String[] args) {
        Vertx vertx = Vertx.vertx();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> shutdownVertx(vertx), "vertx-shutdown-hook"));

        vertx.deployVerticle(new MainVerticle())
            .onSuccess(id -> System.out.println("Vert.x application started, deploymentId=" + id))
            .onFailure(error -> {
                System.err.println("Failed to start Vert.x application");
                error.printStackTrace(System.err);
                vertx.close().onComplete(ignored -> System.exit(1));
            });
    }

    private static void shutdownVertx(Vertx vertx) {
        CountDownLatch latch = new CountDownLatch(1);
        vertx.close().onComplete(ignored -> latch.countDown());
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
        }
    }
}
