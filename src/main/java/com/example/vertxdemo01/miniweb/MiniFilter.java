package com.example.vertxdemo01.miniweb;

@FunctionalInterface
public interface MiniFilter {

    void doFilter(HttpRequest request, HttpResponse response, MiniFilterChain chain) throws Exception;
}
