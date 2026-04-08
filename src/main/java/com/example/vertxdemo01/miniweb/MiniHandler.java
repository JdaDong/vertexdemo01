package com.example.vertxdemo01.miniweb;

@FunctionalInterface
public interface MiniHandler {

    void handle(HttpRequest request, HttpResponse response) throws Exception;
}
