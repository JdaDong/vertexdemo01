package com.example.vertxdemo01.miniweb;

record MatchedRoute<T>(HttpMethod method, String pathPattern, T handler, int score) {

    String metricLabel() {
        return method + " " + pathPattern;
    }
}
