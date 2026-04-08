package com.example.vertxdemo01.miniweb;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

public final class MiniWebServer {

    private final int configuredPort;
    private final Router router = new Router();
    private final ExecutorService requestExecutor = Executors.newCachedThreadPool();
    private final AtomicBoolean running = new AtomicBoolean(false);

    private ServerSocket serverSocket;
    private Thread acceptThread;

    public MiniWebServer(int port) {
        this.configuredPort = port;
    }

    public Router router() {
        return router;
    }

    public synchronized void start() throws IOException {
        if (running.get()) {
            return;
        }

        serverSocket = new ServerSocket(configuredPort);
        running.set(true);

        acceptThread = new Thread(this::acceptLoop, "mini-web-server-acceptor");
        acceptThread.start();
    }

    public synchronized void stop() {
        if (!running.getAndSet(false)) {
            return;
        }

        closeQuietly(serverSocket);
        requestExecutor.shutdownNow();

        if (acceptThread != null) {
            acceptThread.interrupt();
        }
    }

    public int port() {
        if (serverSocket == null) {
            return configuredPort;
        }
        return serverSocket.getLocalPort();
    }

    private void acceptLoop() {
        while (running.get()) {
            try {
                Socket socket = serverSocket.accept();
                requestExecutor.submit(() -> handleConnection(socket));
            } catch (IOException exception) {
                if (running.get()) {
                    exception.printStackTrace(System.err);
                }
            }
        }
    }

    private void handleConnection(Socket socket) {
        try (socket;
             BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
             OutputStream outputStream = socket.getOutputStream()) {

            HttpResponse response = new HttpResponse();
            try {
                HttpRequest request = parseRequest(reader);
                try {
                    router.dispatch(request, response);
                } catch (Exception handlerException) {
                    response.status(500)
                        .text("Handler error: " + handlerException.getMessage());
                }
            } catch (Exception requestException) {
                response.status(400).text("Bad request: " + requestException.getMessage());
            }

            outputStream.write(response.toBytes());
            outputStream.flush();
        } catch (Exception exception) {
            exception.printStackTrace(System.err);
        }
    }

    private HttpRequest parseRequest(BufferedReader reader) throws IOException {
        String requestLine = reader.readLine();
        if (requestLine == null || requestLine.isBlank()) {
            throw new IOException("Empty request line");
        }

        String[] parts = requestLine.split(" ", 3);
        if (parts.length < 3) {
            throw new IOException("Invalid request line: " + requestLine);
        }

        Map<String, String> headers = new LinkedHashMap<>();
        String line;
        while ((line = reader.readLine()) != null && !line.isEmpty()) {
            int separatorIndex = line.indexOf(':');
            if (separatorIndex > 0) {
                String name = line.substring(0, separatorIndex).trim();
                String value = line.substring(separatorIndex + 1).trim();
                headers.put(name, value);
            }
        }

        int contentLength = parseContentLength(firstHeader(headers, "Content-Length"));
        char[] bodyChars = new char[contentLength];
        int totalRead = 0;
        while (totalRead < contentLength) {
            int readCount = reader.read(bodyChars, totalRead, contentLength - totalRead);
            if (readCount == -1) {
                break;
            }
            totalRead += readCount;
        }

        String body = new String(bodyChars, 0, totalRead);
        String target = parts[1];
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
            HttpMethod.from(parts[0]),
            target,
            path,
            queryString,
            parts[2],
            headers,
            parameters,
            body
        );
    }

    private String firstHeader(Map<String, String> headers, String name) {
        return headers.entrySet().stream()
            .filter(entry -> entry.getKey().equalsIgnoreCase(name))
            .map(Map.Entry::getValue)
            .findFirst()
            .orElse(null);
    }

    private Map<String, List<String>> parseParameters(String raw) {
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

    private void mergeParameters(Map<String, List<String>> target, Map<String, List<String>> source) {
        source.forEach((key, values) -> target
            .computeIfAbsent(key, ignored -> new ArrayList<>())
            .addAll(values));
    }

    private String decodeComponent(String value) {
        return URLDecoder.decode(value, StandardCharsets.UTF_8);
    }

    private int parseContentLength(String value) {
        if (value == null || value.isBlank()) {
            return 0;
        }
        return Integer.parseInt(value.trim());
    }

    private void closeQuietly(ServerSocket socket) {
        if (socket == null) {
            return;
        }
        try {
            socket.close();
        } catch (IOException ignored) {
            // ignore
        }
    }
}
