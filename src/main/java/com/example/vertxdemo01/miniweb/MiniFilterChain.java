package com.example.vertxdemo01.miniweb;

@FunctionalInterface
public interface MiniFilterChain {

    void doFilter(HttpRequest request, HttpResponse response) throws Exception;
}
