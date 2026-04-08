package com.example.vertxdemo01.miniweb;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public final class HttpRequest {

    private final HttpMethod method;
    private final String target;
    private final String path;
    private final String queryString;
    private final String version;
    private final Map<String, String> headers;
    private final Map<String, List<String>> parameters;
    private final String body;

    public HttpRequest(HttpMethod method,
                       String target,
                       String path,
                       String queryString,
                       String version,
                       Map<String, String> headers,
                       Map<String, List<String>> parameters,
                       String body) {
        this.method = method;
        this.target = target;
        this.path = path;
        this.queryString = queryString;
        this.version = version;
        this.headers = Collections.unmodifiableMap(new LinkedHashMap<>(headers));
        this.parameters = Collections.unmodifiableMap(parameters.entrySet().stream()
            .collect(Collectors.toMap(
                Map.Entry::getKey,
                entry -> List.copyOf(entry.getValue()),
                (left, right) -> right,
                LinkedHashMap::new
            )));
        this.body = body;
    }

    public HttpMethod method() {
        return method;
    }

    public String target() {
        return target;
    }

    public String path() {
        return path;
    }

    public String queryString() {
        return queryString;
    }

    public String version() {
        return version;
    }

    public Map<String, String> headers() {
        return headers;
    }

    public String header(String name) {
        return headers.entrySet().stream()
            .filter(entry -> entry.getKey().equalsIgnoreCase(name))
            .map(Map.Entry::getValue)
            .findFirst()
            .orElse(null);
    }

    public Map<String, List<String>> parameters() {
        return parameters;
    }

    public String parameter(String name) {
        List<String> values = parameters.get(name);
        if (values == null || values.isEmpty()) {
            return null;
        }
        return values.get(0);
    }

    public String body() {
        return body;
    }

    public byte[] bodyBytes() {
        return body.getBytes(StandardCharsets.UTF_8);
    }
}
