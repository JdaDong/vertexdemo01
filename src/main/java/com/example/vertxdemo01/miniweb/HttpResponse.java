package com.example.vertxdemo01.miniweb;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class HttpResponse {

    private static final String CRLF = "\r\n";
    private static final Map<Integer, String> DEFAULT_REASON_PHRASES = Map.ofEntries(
        Map.entry(200, "OK"),
        Map.entry(201, "Created"),
        Map.entry(204, "No Content"),
        Map.entry(302, "Found"),
        Map.entry(400, "Bad Request"),
        Map.entry(401, "Unauthorized"),
        Map.entry(403, "Forbidden"),
        Map.entry(404, "Not Found"),
        Map.entry(405, "Method Not Allowed"),
        Map.entry(500, "Internal Server Error"),
        Map.entry(501, "Not Implemented"),
        Map.entry(503, "Service Unavailable"),
        Map.entry(504, "Gateway Timeout")
    );

    private int statusCode = 200;
    private String reasonPhrase = "OK";
    private final Map<String, List<String>> headers = new LinkedHashMap<>();
    private byte[] body = new byte[0];

    public HttpResponse() {
        header("Server", "MiniWebServer/1.0");
        header("Connection", "close");
    }

    public HttpResponse status(int code) {
        return status(code, DEFAULT_REASON_PHRASES.getOrDefault(code, "Unknown Status"));
    }

    public HttpResponse status(int code, String reason) {
        this.statusCode = code;
        this.reasonPhrase = reason;
        return this;
    }

    public HttpResponse header(String name, String value) {
        headers.put(name, new ArrayList<>(List.of(value)));
        return this;
    }

    public HttpResponse addHeader(String name, String value) {
        headers.computeIfAbsent(name, ignored -> new ArrayList<>()).add(value);
        return this;
    }

    public HttpResponse text(String content) {
        return body(content, "text/plain; charset=UTF-8");
    }

    public HttpResponse json(String content) {
        return body(content, "application/json; charset=UTF-8");
    }

    public HttpResponse body(String content, String contentType) {
        return body(content.getBytes(StandardCharsets.UTF_8), contentType);
    }

    public HttpResponse body(byte[] content) {
        this.body = Arrays.copyOf(content, content.length);
        return this;
    }

    public HttpResponse body(byte[] content, String contentType) {
        body(content);
        if (contentType != null && !contentType.isBlank()) {
            header("Content-Type", contentType);
        }
        return this;
    }

    public boolean streaming() {
        return false;
    }

    int statusCode() {
        return statusCode;
    }

    String reasonPhrase() {
        return reasonPhrase;
    }

    Map<String, List<String>> headers() {
        Map<String, List<String>> copy = new LinkedHashMap<>();
        headers.forEach((name, values) -> copy.put(name, List.copyOf(values)));
        return copy;
    }

    byte[] bodyBytesCopy() {
        return Arrays.copyOf(body, body.length);
    }

    public byte[] toBytes() {
        if (streaming()) {
            return new HttpResponse()
                .status(501, "Not Implemented")
                .text("Streaming response is not supported by this container")
                .toBytes();
        }

        header("Content-Length", String.valueOf(body.length));

        StringBuilder headBuilder = new StringBuilder()
            .append("HTTP/1.1 ")
            .append(statusCode)
            .append(' ')
            .append(reasonPhrase)
            .append(CRLF);

        headers.forEach((name, values) -> values.forEach(value -> headBuilder
            .append(name)
            .append(": ")
            .append(value)
            .append(CRLF)));

        headBuilder.append(CRLF);

        byte[] headBytes = headBuilder.toString().getBytes(StandardCharsets.UTF_8);
        byte[] responseBytes = new byte[headBytes.length + body.length];
        System.arraycopy(headBytes, 0, responseBytes, 0, headBytes.length);
        System.arraycopy(body, 0, responseBytes, headBytes.length, body.length);
        return responseBytes;
    }
}
