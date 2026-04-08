package com.example.vertxdemo01.miniweb;

import java.io.IOException;
import java.io.InputStream;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class MiniHttpSupport {

    private static final byte[] HEADER_DELIMITER = new byte[] {'\r', '\n', '\r', '\n'};

    private MiniHttpSupport() {
    }

    static HttpRequest readRequest(InputStream inputStream) throws IOException {
        RequestBytesAccumulator accumulator = new RequestBytesAccumulator();
        byte[] readBuffer = new byte[4 * 1024];

        while (true) {
            int readCount = inputStream.read(readBuffer);
            if (readCount == -1) {
                if (accumulator.size() == 0) {
                    throw new IOException("Empty request line");
                }
                throw new IOException("Connection closed before request completed");
            }

            accumulator.append(readBuffer, 0, readCount);
            if (isRequestComplete(accumulator.array(), accumulator.size())) {
                return parseRequest(accumulator.array(), accumulator.size());
            }
        }
    }

    static boolean isRequestComplete(byte[] requestBytes, int length) {
        int expectedSize = expectedRequestSize(requestBytes, length);
        return expectedSize >= 0 && length >= expectedSize;
    }

    static HttpRequest parseRequest(byte[] requestBytes, int length) throws IOException {
        int headerEndIndex = findHeaderEnd(requestBytes, length);
        if (headerEndIndex < 0) {
            throw new IOException("Incomplete request headers");
        }

        String head = new String(requestBytes, 0, headerEndIndex, StandardCharsets.UTF_8);
        String[] lines = head.split("\\r\\n");
        if (lines.length == 0 || lines[0].isBlank()) {
            throw new IOException("Empty request line");
        }

        String[] requestLineParts = lines[0].split(" ", 3);
        if (requestLineParts.length < 3) {
            throw new IOException("Invalid request line: " + lines[0]);
        }

        Map<String, String> headers = parseHeaders(lines);
        int contentLength = parseContentLength(firstHeader(headers, "Content-Length"));
        int bodyStartIndex = headerEndIndex + HEADER_DELIMITER.length;
        if (length < bodyStartIndex + contentLength) {
            throw new IOException("Incomplete request body");
        }

        String body = new String(requestBytes, bodyStartIndex, contentLength, StandardCharsets.UTF_8);
        String target = requestLineParts[1];
        String path = target;
        String queryString = null;
        int queryIndex = target.indexOf('?');
        if (queryIndex >= 0) {
            path = target.substring(0, queryIndex);
            queryString = target.substring(queryIndex + 1);
        }

        Map<String, List<String>> parameters = parseParameters(queryString);
        String contentType = firstHeader(headers, "Content-Type");
        if (contentType != null && contentType.startsWith("application/x-www-form-urlencoded") && !body.isBlank()) {
            mergeParameters(parameters, parseParameters(body));
        }

        return new HttpRequest(
            HttpMethod.from(requestLineParts[0]),
            target,
            PathPatternMatcher.normalizePath(path),
            queryString,
            requestLineParts[2],
            headers,
            parameters,
            body
        );
    }

    static HttpResponse dispatch(Router router, HttpRequest request, String serverName) {
        HttpResponse response = baseResponse(serverName);
        try {
            router.dispatch(request, response);
        } catch (Exception handlerException) {
            response.status(500).text("Handler error: " + messageOf(handlerException));
        }
        return response;
    }

    static HttpResponse badRequest(String serverName, Exception exception) {
        return baseResponse(serverName).status(400).text("Bad request: " + messageOf(exception));
    }

    static HttpResponse internalError(String serverName, Throwable throwable) {
        return baseResponse(serverName).status(500).text("Handler error: " + messageOf(throwable));
    }

    static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Exception ignored) {
            // ignore
        }
    }

    private static HttpResponse baseResponse(String serverName) {
        return new HttpResponse().header("Server", serverName);
    }

    private static int expectedRequestSize(byte[] requestBytes, int length) {
        int headerEndIndex = findHeaderEnd(requestBytes, length);
        if (headerEndIndex < 0) {
            return -1;
        }

        String headersText = new String(requestBytes, 0, headerEndIndex, StandardCharsets.UTF_8);
        int contentLength = 0;
        String[] lines = headersText.split("\\r\\n");
        for (int i = 1; i < lines.length; i++) {
            String line = lines[i];
            int separatorIndex = line.indexOf(':');
            if (separatorIndex <= 0) {
                continue;
            }
            String name = line.substring(0, separatorIndex).trim();
            if (name.equalsIgnoreCase("Content-Length")) {
                String value = line.substring(separatorIndex + 1).trim();
                contentLength = parseContentLength(value);
                break;
            }
        }
        return headerEndIndex + HEADER_DELIMITER.length + contentLength;
    }

    private static int findHeaderEnd(byte[] requestBytes, int length) {
        for (int index = 0; index <= length - HEADER_DELIMITER.length; index++) {
            boolean matched = true;
            for (int offset = 0; offset < HEADER_DELIMITER.length; offset++) {
                if (requestBytes[index + offset] != HEADER_DELIMITER[offset]) {
                    matched = false;
                    break;
                }
            }
            if (matched) {
                return index;
            }
        }
        return -1;
    }

    private static Map<String, String> parseHeaders(String[] lines) {
        Map<String, String> headers = new LinkedHashMap<>();
        for (int i = 1; i < lines.length; i++) {
            String line = lines[i];
            int separatorIndex = line.indexOf(':');
            if (separatorIndex <= 0) {
                continue;
            }
            String name = line.substring(0, separatorIndex).trim();
            String value = line.substring(separatorIndex + 1).trim();
            headers.put(name, value);
        }
        return headers;
    }

    private static String firstHeader(Map<String, String> headers, String name) {
        return headers.entrySet().stream()
            .filter(entry -> entry.getKey().equalsIgnoreCase(name))
            .map(Map.Entry::getValue)
            .findFirst()
            .orElse(null);
    }

    private static Map<String, List<String>> parseParameters(String raw) {
        Map<String, List<String>> parameters = new LinkedHashMap<>();
        if (raw == null || raw.isBlank()) {
            return parameters;
        }

        String[] parts = raw.split("&");
        for (String part : parts) {
            if (part.isBlank()) {
                continue;
            }

            String[] keyValue = part.split("=", 2);
            String key = decodeComponent(keyValue[0]);
            String value = keyValue.length > 1 ? decodeComponent(keyValue[1]) : "";
            parameters.computeIfAbsent(key, ignored -> new ArrayList<>()).add(value);
        }
        return parameters;
    }

    private static void mergeParameters(Map<String, List<String>> target, Map<String, List<String>> source) {
        source.forEach((key, values) -> target.computeIfAbsent(key, ignored -> new ArrayList<>()).addAll(values));
    }

    private static String decodeComponent(String value) {
        return URLDecoder.decode(value, StandardCharsets.UTF_8);
    }

    private static int parseContentLength(String value) {
        if (value == null || value.isBlank()) {
            return 0;
        }
        return Integer.parseInt(value.trim());
    }

    private static String messageOf(Throwable throwable) {
        String message = throwable.getMessage();
        if (message == null || message.isBlank()) {
            return throwable.getClass().getSimpleName();
        }
        return message;
    }
}
