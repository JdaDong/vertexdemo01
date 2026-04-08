package com.example.vertxdemo01.miniweb.servlet;

import jakarta.servlet.http.Cookie;
import java.util.ArrayList;
import java.util.List;

final class CookieSupport {

    static final String SESSION_COOKIE_NAME = "JSESSIONID";

    private CookieSupport() {
    }

    static Cookie[] parseRequestCookies(String headerValue) {
        if (headerValue == null || headerValue.isBlank()) {
            return new Cookie[0];
        }

        List<Cookie> cookies = new ArrayList<>();
        String[] pairs = headerValue.split(";");
        for (String pair : pairs) {
            String trimmed = pair.trim();
            if (trimmed.isEmpty()) {
                continue;
            }

            String[] keyValue = trimmed.split("=", 2);
            if (keyValue.length == 0 || keyValue[0].isBlank()) {
                continue;
            }

            String value = keyValue.length > 1 ? stripQuotes(keyValue[1].trim()) : "";
            cookies.add(new Cookie(keyValue[0].trim(), value));
        }
        return cookies.toArray(Cookie[]::new);
    }

    static Cookie createSessionCookie(String sessionId) {
        Cookie cookie = new Cookie(SESSION_COOKIE_NAME, sessionId);
        cookie.setHttpOnly(true);
        cookie.setPath("/");
        return cookie;
    }

    static Cookie expireSessionCookie() {
        Cookie cookie = new Cookie(SESSION_COOKIE_NAME, "");
        cookie.setHttpOnly(true);
        cookie.setPath("/");
        cookie.setMaxAge(0);
        return cookie;
    }

    static String toSetCookieHeader(Cookie cookie) {
        StringBuilder builder = new StringBuilder(cookie.getName()).append('=').append(cookie.getValue() == null ? "" : cookie.getValue());

        if (cookie.getPath() != null && !cookie.getPath().isBlank()) {
            builder.append("; Path=").append(cookie.getPath());
        }
        if (cookie.getDomain() != null && !cookie.getDomain().isBlank()) {
            builder.append("; Domain=").append(cookie.getDomain());
        }
        if (cookie.getMaxAge() >= 0) {
            builder.append("; Max-Age=").append(cookie.getMaxAge());
        }
        if (cookie.getSecure()) {
            builder.append("; Secure");
        }
        if (cookie.isHttpOnly()) {
            builder.append("; HttpOnly");
        }
        return builder.toString();
    }

    private static String stripQuotes(String value) {
        if (value.length() >= 2 && value.startsWith("\"") && value.endsWith("\"")) {
            return value.substring(1, value.length() - 1);
        }
        return value;
    }
}
