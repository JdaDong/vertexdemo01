package com.example.vertxdemo01.miniweb;

import java.util.concurrent.CompletionStage;

@FunctionalInterface
public interface AsyncMiniHandler {

    CompletionStage<HttpResponse> handle(HttpRequest request) throws Exception;
}
