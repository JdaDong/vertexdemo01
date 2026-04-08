package com.example.vertxdemo01.miniweb.servlet;

import com.example.vertxdemo01.miniweb.HttpResponse;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.WriteListener;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletResponse;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.lang.reflect.Proxy;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

final class ServletResponseAdapter {

    private final HttpResponse target;
    private final Map<String, List<String>> headers = new LinkedHashMap<>();
    private final List<Cookie> cookies = new ArrayList<>();
    private final ByteArrayOutputStream bodyBuffer = new ByteArrayOutputStream();
    private final ServletOutputStream outputStream = new BufferingServletOutputStream(bodyBuffer);
    private final HttpServletResponse proxy;

    private PrintWriter writer;
    private int statusCode = 200;
    private String contentType;
    private String characterEncoding = StandardCharsets.UTF_8.name();
    private boolean committed;
    private Locale locale = Locale.getDefault();

    ServletResponseAdapter(HttpResponse target) {
        this.target = target;
        this.proxy = createProxy();
    }

    HttpServletResponse proxy() {
        return proxy;
    }

    void addCookie(Cookie cookie) {
        ensureNotCommitted();
        cookies.add(cookie);
    }

    void commit() throws IOException {
        if (writer != null) {
            writer.flush();
        }

        target.status(statusCode);
        headers.forEach((name, values) -> {
            if (values.isEmpty()) {
                return;
            }
            target.header(name, values.get(0));
            for (int i = 1; i < values.size(); i++) {
                target.addHeader(name, values.get(i));
            }
        });
        if (contentType != null && !containsHeaderIgnoreCase("Content-Type")) {
            target.header("Content-Type", contentType);
        }
        cookies.forEach(cookie -> target.addHeader("Set-Cookie", CookieSupport.toSetCookieHeader(cookie)));
        target.body(bodyBuffer.toByteArray());
        committed = true;
    }

    private HttpServletResponse createProxy() {
        return (HttpServletResponse) Proxy.newProxyInstance(
            ServletResponseAdapter.class.getClassLoader(),
            new Class<?>[]{HttpServletResponse.class},
            (proxyInstance, method, args) -> {
                String methodName = method.getName();
                switch (methodName) {
                    case "setStatus":
                        statusCode = (Integer) args[0];
                        return null;
                    case "getStatus":
                        return statusCode;
                    case "sendError":
                        handleSendError(args);
                        return null;
                    case "sendRedirect":
                        statusCode = 302;
                        setHeader("Location", (String) args[0]);
                        committed = true;
                        return null;
                    case "addCookie":
                        addCookie((Cookie) args[0]);
                        return null;
                    case "setHeader":
                        setHeader((String) args[0], String.valueOf(args[1]));
                        return null;
                    case "addHeader":
                        addHeader((String) args[0], String.valueOf(args[1]));
                        return null;
                    case "containsHeader":
                        return containsHeaderIgnoreCase((String) args[0]);
                    case "getHeader":
                        return firstHeaderValue((String) args[0]);
                    case "getHeaders":
                        return headerValues((String) args[0]);
                    case "getHeaderNames":
                        return headerNames();
                    case "setIntHeader":
                        setHeader((String) args[0], String.valueOf(args[1]));
                        return null;
                    case "addIntHeader":
                        addHeader((String) args[0], String.valueOf(args[1]));
                        return null;
                    case "setDateHeader":
                        setHeader((String) args[0], String.valueOf(args[1]));
                        return null;
                    case "addDateHeader":
                        addHeader((String) args[0], String.valueOf(args[1]));
                        return null;
                    case "setContentType":
                        contentType = (String) args[0];
                        setHeader("Content-Type", contentType);
                        return null;
                    case "getContentType":
                        return contentType;
                    case "setCharacterEncoding":
                        characterEncoding = (String) args[0];
                        return null;
                    case "getCharacterEncoding":
                        return characterEncoding;
                    case "getWriter":
                        return getOrCreateWriter();
                    case "getOutputStream":
                        return outputStream;
                    case "flushBuffer":
                        flush();
                        committed = true;
                        return null;
                    case "resetBuffer":
                        ensureNotCommitted();
                        bodyBuffer.reset();
                        return null;
                    case "reset":
                        ensureNotCommitted();
                        headers.clear();
                        cookies.clear();
                        bodyBuffer.reset();
                        statusCode = 200;
                        contentType = null;
                        characterEncoding = StandardCharsets.UTF_8.name();
                        return null;
                    case "isCommitted":
                        return committed;
                    case "setContentLength":
                        setHeader("Content-Length", String.valueOf(args[0]));
                        return null;
                    case "setContentLengthLong":
                        setHeader("Content-Length", String.valueOf(args[0]));
                        return null;
                    case "setBufferSize":
                        return null;
                    case "getBufferSize":
                        return bodyBuffer.size();
                    case "setLocale":
                        locale = (Locale) args[0];
                        return null;
                    case "getLocale":
                        return locale;
                    case "encodeURL":
                    case "encodeRedirectURL":
                    case "encodeUrl":
                    case "encodeRedirectUrl":
                        return args[0];
                    default:
                        return ServletAdapterSupport.defaultValue(method.getReturnType());
                }
            }
        );
    }

    private PrintWriter getOrCreateWriter() {
        if (writer == null) {
            if (contentType == null) {
                contentType = "text/plain; charset=" + characterEncoding;
                setHeader("Content-Type", contentType);
            }
            writer = new PrintWriter(new OutputStreamWriter(bodyBuffer, Charset.forName(characterEncoding)), true);
        }
        return writer;
    }

    private void flush() {
        if (writer != null) {
            writer.flush();
        }
    }

    private void handleSendError(Object[] args) throws IOException {
        ensureNotCommitted();
        bodyBuffer.reset();
        statusCode = (Integer) args[0];
        String message = args.length > 1 && args[1] != null ? String.valueOf(args[1]) : "";
        contentType = "text/plain; charset=" + characterEncoding;
        setHeader("Content-Type", contentType);
        if (!message.isEmpty()) {
            bodyBuffer.write(message.getBytes(Charset.forName(characterEncoding)));
        }
        committed = true;
    }

    private void ensureNotCommitted() {
        if (committed) {
            throw new IllegalStateException("Response already committed");
        }
    }

    private void setHeader(String name, String value) {
        headers.put(name, new ArrayList<>(List.of(value)));
        if ("Content-Type".equalsIgnoreCase(name)) {
            contentType = value;
        }
    }

    private void addHeader(String name, String value) {
        headers.computeIfAbsent(name, ignored -> new ArrayList<>()).add(value);
        if ("Content-Type".equalsIgnoreCase(name)) {
            contentType = value;
        }
    }

    private boolean containsHeaderIgnoreCase(String name) {
        if ("Set-Cookie".equalsIgnoreCase(name) && !cookies.isEmpty()) {
            return true;
        }
        return headers.keySet().stream().anyMatch(headerName -> headerName.equalsIgnoreCase(name));
    }

    private String firstHeaderValue(String name) {
        List<String> values = headerValues(name);
        if (values.isEmpty()) {
            return null;
        }
        return values.get(0);
    }

    private List<String> headerValues(String name) {
        if ("Set-Cookie".equalsIgnoreCase(name)) {
            return cookieHeaderValues();
        }
        return headers.entrySet().stream()
            .filter(entry -> entry.getKey().equalsIgnoreCase(name))
            .map(Map.Entry::getValue)
            .findFirst()
            .map(Collections::unmodifiableList)
            .orElse(List.of());
    }

    private Set<String> headerNames() {
        Set<String> names = new LinkedHashSet<>(headers.keySet());
        if (!cookies.isEmpty()) {
            names.add("Set-Cookie");
        }
        return names;
    }

    private List<String> cookieHeaderValues() {
        if (cookies.isEmpty()) {
            return List.of();
        }
        return cookies.stream()
            .map(CookieSupport::toSetCookieHeader)
            .toList();
    }

    private static final class BufferingServletOutputStream extends ServletOutputStream {

        private final ByteArrayOutputStream delegate;

        private BufferingServletOutputStream(ByteArrayOutputStream delegate) {
            this.delegate = delegate;
        }

        @Override
        public boolean isReady() {
            return true;
        }

        @Override
        public void setWriteListener(WriteListener writeListener) {
            throw new UnsupportedOperationException("Async write is not supported");
        }

        @Override
        public void write(int b) {
            delegate.write(b);
        }
    }
}
