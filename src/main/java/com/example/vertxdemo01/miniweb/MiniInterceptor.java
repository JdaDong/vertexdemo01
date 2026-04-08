package com.example.vertxdemo01.miniweb;

public interface MiniInterceptor {

    default boolean preHandle(HttpRequest request, HttpResponse response) throws Exception {
        return true;
    }

    default void postHandle(HttpRequest request, HttpResponse response) throws Exception {
    }

    default void afterCompletion(HttpRequest request, HttpResponse response, Throwable failure) throws Exception {
    }
}
