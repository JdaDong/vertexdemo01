package com.example.vertxdemo01.miniweb;

public final class StreamingHttpResponse extends HttpResponse {

    private final StreamingResponseBodyWriter bodyWriter;

    public StreamingHttpResponse(StreamingResponseBodyWriter bodyWriter) {
        if (bodyWriter == null) {
            throw new IllegalArgumentException("bodyWriter must not be null");
        }
        this.bodyWriter = bodyWriter;
    }

    public static StreamingHttpResponse sse(StreamingResponseBodyWriter bodyWriter) {
        return new StreamingHttpResponse(bodyWriter)
            .header("Content-Type", "text/event-stream; charset=UTF-8")
            .header("Cache-Control", "no-cache");
    }

    public static StreamingHttpResponse ndjson(StreamingResponseBodyWriter bodyWriter) {
        return new StreamingHttpResponse(bodyWriter)
            .header("Content-Type", "application/x-ndjson; charset=UTF-8");
    }

    public StreamingResponseBodyWriter bodyWriter() {
        return bodyWriter;
    }

    public boolean streaming() {
        return true;
    }

    @Override
    public StreamingHttpResponse status(int code) {
        super.status(code);
        return this;
    }

    @Override
    public StreamingHttpResponse status(int code, String reason) {
        super.status(code, reason);
        return this;
    }

    @Override
    public StreamingHttpResponse header(String name, String value) {
        super.header(name, value);
        return this;
    }

    @Override
    public StreamingHttpResponse addHeader(String name, String value) {
        super.addHeader(name, value);
        return this;
    }
}
