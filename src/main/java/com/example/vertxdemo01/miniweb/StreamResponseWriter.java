package com.example.vertxdemo01.miniweb;

import java.util.concurrent.CompletionStage;

public interface StreamResponseWriter {

    CompletionStage<Void> write(String chunk);

    CompletionStage<Void> write(byte[] chunk);
}
