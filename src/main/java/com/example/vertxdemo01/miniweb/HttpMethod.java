package com.example.vertxdemo01.miniweb;

public enum HttpMethod {
    GET,
    POST,
    PUT,
    DELETE,
    PATCH,
    HEAD,
    OPTIONS,
    TRACE;

    public static HttpMethod from(String value) {
        return HttpMethod.valueOf(value.trim().toUpperCase());
    }
}
