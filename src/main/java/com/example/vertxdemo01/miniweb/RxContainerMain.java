package com.example.vertxdemo01.miniweb;

import io.reactivex.rxjava3.core.Single;
import java.util.concurrent.TimeUnit;

public final class RxContainerMain {

    private RxContainerMain() {
    }

    public static void main(String[] args) throws Exception {
        int port = resolvePort();
        RxMiniWebServer server = new RxMiniWebServer(port);

        server.router()
            .get("/", request -> Single.just(new HttpResponse().text("Hello from RxMiniWebServer")))
            .get("/health", request -> Single.just(new HttpResponse().json("{\"status\":\"UP\",\"mode\":\"RXJAVA\"}")))
            .get("/rx/slow", request -> {
                long delay = parseDelay(request.parameter("delay"));
                return Single.timer(delay, TimeUnit.MILLISECONDS)
                    .map(ignored -> new HttpResponse().json("{\"delay\":" + delay + ",\"path\":\"" + request.path() + "\"}"));
            })
            .post("/echo", request -> Single.fromSupplier(() -> new HttpResponse().text(request.body())));

        server.start();
        System.out.printf("RxJava mini web container started on http://localhost:%d/%n", server.port());

        Runtime.getRuntime().addShutdownHook(new Thread(server::stop, "rx-mini-web-server-shutdown"));
    }

    private static long parseDelay(String rawDelay) {
        if (rawDelay == null || rawDelay.isBlank()) {
            return 300;
        }
        return Long.parseLong(rawDelay);
    }

    private static int resolvePort() {
        String rawPort = System.getProperty("mini.rx.port", System.getenv().getOrDefault("MINI_RX_PORT", "9898"));
        return Integer.parseInt(rawPort);
    }
}
