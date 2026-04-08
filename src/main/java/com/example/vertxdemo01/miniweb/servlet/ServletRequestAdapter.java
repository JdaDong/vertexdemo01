package com.example.vertxdemo01.miniweb.servlet;

import com.example.vertxdemo01.miniweb.HttpRequest;
import com.example.vertxdemo01.miniweb.PathPatternMatcher;
import jakarta.servlet.DispatcherType;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletContext;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpSession;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.StringReader;
import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

final class ServletRequestAdapter {

    private ServletRequestAdapter() {
    }

    static HttpServletRequest adapt(HttpRequest request,
                                    ServletContext servletContext,
                                    ServletResponseAdapter responseAdapter,
                                    MiniSessionManager sessionManager,
                                    String servletPattern) {
        RequestState state = new RequestState(request, servletContext, responseAdapter, sessionManager, servletPattern);

        return (HttpServletRequest) Proxy.newProxyInstance(
            ServletRequestAdapter.class.getClassLoader(),
            new Class<?>[]{HttpServletRequest.class},
            (proxy, method, args) -> state.invoke(method.getName(), method.getReturnType(), args)
        );
    }

    private static final class RequestState {

        private final HttpRequest request;
        private final ServletContext servletContext;
        private final ServletResponseAdapter responseAdapter;
        private final MiniSessionManager sessionManager;
        private final String servletPattern;
        private final Map<String, Object> attributes = new LinkedHashMap<>();
        private final Cookie[] cookies;
        private final String requestedSessionId;
        private final boolean requestedSessionIdFromCookie;
        private final boolean requestedSessionIdValid;

        private MiniHttpSession session;

        private RequestState(HttpRequest request,
                             ServletContext servletContext,
                             ServletResponseAdapter responseAdapter,
                             MiniSessionManager sessionManager,
                             String servletPattern) {
            this.request = request;
            this.servletContext = servletContext;
            this.responseAdapter = responseAdapter;
            this.sessionManager = sessionManager;
            this.servletPattern = servletPattern;
            this.cookies = CookieSupport.parseRequestCookies(request.header("Cookie"));
            this.requestedSessionId = resolveRequestedSessionId(cookies);
            this.requestedSessionIdFromCookie = requestedSessionId != null;
            this.requestedSessionIdValid = sessionManager.isValidSessionId(requestedSessionId);
        }

        private Object invoke(String methodName, Class<?> returnType, Object[] args) {
            switch (methodName) {
                case "getMethod":
                    return request.method().name();
                case "getRequestURI":
                    return request.path();
                case "getRequestURL":
                    return new StringBuffer(buildRequestUrl(request));
                case "getProtocol":
                    return request.version();
                case "getHeader":
                    return request.header((String) args[0]);
                case "getHeaders":
                    return headerValues(request, (String) args[0]);
                case "getHeaderNames":
                    return Collections.enumeration(request.headers().keySet());
                case "getQueryString":
                    return request.queryString();
                case "getParameter":
                    return request.parameter((String) args[0]);
                case "getParameterNames":
                    return Collections.enumeration(request.parameters().keySet());
                case "getParameterValues":
                    return parameterValues(request, (String) args[0]);
                case "getParameterMap":
                    return parameterMap(request);
                case "getCharacterEncoding":
                    return "UTF-8";
                case "getContentType":
                    return request.header("Content-Type");
                case "getContentLength":
                    return request.bodyBytes().length;
                case "getContentLengthLong":
                    return (long) request.bodyBytes().length;
                case "getReader":
                    return new BufferedReader(new StringReader(request.body()));
                case "getInputStream":
                    return new ByteArrayServletInputStream(request.bodyBytes());
                case "getAttribute":
                    return attributes.get((String) args[0]);
                case "setAttribute":
                    attributes.put((String) args[0], args[1]);
                    return null;
                case "removeAttribute":
                    attributes.remove((String) args[0]);
                    return null;
                case "getAttributeNames":
                    return Collections.enumeration(attributes.keySet());
                case "getScheme":
                    return "http";
                case "getServerName":
                    return resolveServerName(request);
                case "getServerPort":
                    return resolveServerPort(request);
                case "getRemoteAddr":
                case "getLocalAddr":
                    return "127.0.0.1";
                case "getRemoteHost":
                case "getLocalName":
                    return resolveServerName(request);
                case "getLocalPort":
                    return resolveServerPort(request);
                case "getContextPath":
                    return servletContext.getContextPath();
                case "getServletPath":
                    return PathPatternMatcher.servletPath(servletPattern, request.path());
                case "getPathInfo":
                    return PathPatternMatcher.pathInfo(servletPattern, request.path());
                case "getPathTranslated":
                    return null;
                case "getLocale":
                    return Locale.getDefault();
                case "getLocales":
                    return Collections.enumeration(List.of(Locale.getDefault()));
                case "isSecure":
                    return false;
                case "getDispatcherType":
                    return DispatcherType.REQUEST;
                case "getDateHeader":
                    return -1L;
                case "getIntHeader":
                    return parseIntHeader(request.header((String) args[0]));
                case "getCookies":
                    return cookies.length == 0 ? null : cookies.clone();
                case "getRequestedSessionId":
                    return requestedSessionId;
                case "getServletContext":
                    return servletContext;
                case "getSession":
                    if (args == null || args.length == 0) {
                        return getSession(true);
                    }
                    return getSession((Boolean) args[0]);
                case "changeSessionId":
                    return changeSessionId();
                case "isRequestedSessionIdValid":
                    return requestedSessionIdValid;
                case "isRequestedSessionIdFromCookie":
                    return requestedSessionIdFromCookie;
                case "isRequestedSessionIdFromURL":
                case "isRequestedSessionIdFromUrl":
                    return false;
                case "isAsyncStarted":
                case "isAsyncSupported":
                    return false;
                case "getRemotePort":
                    return 0;
                case "getAuthType":
                case "getContextPathTranslated":
                case "getRemoteUser":
                case "getRequestId":
                case "getProtocolRequestId":
                    return null;
                case "getTrailerFields":
                    return Map.of();
                case "isTrailerFieldsReady":
                    return true;
                case "authenticate":
                    return false;
                default:
                    return ServletAdapterSupport.defaultValue(returnType);
            }
        }

        private HttpSession getSession(boolean create) {
            MiniHttpSession currentSession = currentSession();
            if (currentSession != null) {
                currentSession.markAccessedInRequest();
                return currentSession;
            }

            if (requestedSessionIdFromCookie) {
                MiniHttpSession existingSession = sessionManager.findSession(requestedSessionId);
                if (existingSession != null) {
                    session = existingSession;
                    return session;
                }
            }

            if (!create) {
                return null;
            }

            session = sessionManager.createSession();
            responseAdapter.addCookie(CookieSupport.createSessionCookie(session.getId()));
            return session;
        }

        private String changeSessionId() {
            MiniHttpSession currentSession = currentSession();
            if (currentSession == null) {
                throw new IllegalStateException("No active session");
            }
            String newId = sessionManager.changeSessionId(currentSession);
            responseAdapter.addCookie(CookieSupport.createSessionCookie(newId));
            return newId;
        }

        private MiniHttpSession currentSession() {
            if (session == null) {
                return null;
            }
            if (session.isInvalidated()) {
                session = null;
                return null;
            }
            return session;
        }

        private String resolveRequestedSessionId(Cookie[] cookies) {
            for (Cookie cookie : cookies) {
                if (CookieSupport.SESSION_COOKIE_NAME.equals(cookie.getName())) {
                    return cookie.getValue();
                }
            }
            return null;
        }
    }

    private static Enumeration<String> headerValues(HttpRequest request, String headerName) {
        String value = request.header(headerName);
        if (value == null) {
            return Collections.emptyEnumeration();
        }
        return Collections.enumeration(List.of(value));
    }

    private static String[] parameterValues(HttpRequest request, String name) {
        List<String> values = request.parameters().get(name);
        if (values == null) {
            return null;
        }
        return values.toArray(String[]::new);
    }

    private static Map<String, String[]> parameterMap(HttpRequest request) {
        Map<String, String[]> parameterMap = new LinkedHashMap<>();
        request.parameters().forEach((key, values) -> parameterMap.put(key, values.toArray(String[]::new)));
        return parameterMap;
    }

    private static String buildRequestUrl(HttpRequest request) {
        int port = resolveServerPort(request);
        StringBuilder builder = new StringBuilder("http://").append(resolveServerName(request));
        if (port != 80) {
            builder.append(':').append(port);
        }
        builder.append(request.path());
        return builder.toString();
    }

    private static String resolveServerName(HttpRequest request) {
        String host = request.header("Host");
        if (host == null || host.isBlank()) {
            return "localhost";
        }
        int separatorIndex = host.indexOf(':');
        if (separatorIndex >= 0) {
            return host.substring(0, separatorIndex);
        }
        return host;
    }

    private static int resolveServerPort(HttpRequest request) {
        String host = request.header("Host");
        if (host == null || host.isBlank()) {
            return 80;
        }
        int separatorIndex = host.indexOf(':');
        if (separatorIndex < 0) {
            return 80;
        }
        return Integer.parseInt(host.substring(separatorIndex + 1));
    }

    private static int parseIntHeader(String value) {
        if (value == null || value.isBlank()) {
            return -1;
        }
        return Integer.parseInt(value);
    }

    private static final class ByteArrayServletInputStream extends ServletInputStream {

        private final ByteArrayInputStream delegate;

        private ByteArrayServletInputStream(byte[] bytes) {
            this.delegate = new ByteArrayInputStream(bytes);
        }

        @Override
        public boolean isFinished() {
            return delegate.available() == 0;
        }

        @Override
        public boolean isReady() {
            return true;
        }

        @Override
        public void setReadListener(ReadListener readListener) {
            throw new UnsupportedOperationException("Async read is not supported");
        }

        @Override
        public int read() {
            return delegate.read();
        }
    }
}
