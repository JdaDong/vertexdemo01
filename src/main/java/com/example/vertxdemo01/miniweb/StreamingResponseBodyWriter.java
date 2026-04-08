package com.example.vertxdemo01.miniweb;

import java.util.concurrent.CompletionStage;

@FunctionalInterface
public interface StreamingResponseBodyWriter {

    CompletionStage<Void> writeTo(StreamResponseWriter writer) throws Exception;
}
