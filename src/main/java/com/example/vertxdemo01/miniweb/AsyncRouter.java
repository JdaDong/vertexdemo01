package com.example.vertxdemo01.miniweb;

import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;

public final class AsyncRouter {

    private final List<RouteDefinition> routes = new CopyOnWriteArrayList<>();

    public AsyncRouter get(String path, AsyncMiniHandler handler) {
        return route(HttpMethod.GET, path, handler);
    }

    public AsyncRouter post(String path, AsyncMiniHandler handler) {
        return route(HttpMethod.POST, path, handler);
    }

    public AsyncRouter all(String path, AsyncMiniHandler handler) {
        for (HttpMethod method : HttpMethod.values()) {
            route(method, path, handler);
        }
        return this;
    }

    public AsyncRouter route(HttpMethod method, String pathPattern, AsyncMiniHandler handler) {
        String normalizedPattern = PathPatternMatcher.normalizePattern(pathPattern);
        routes.removeIf(route -> route.method() == method && route.pathPattern().equals(normalizedPattern));
        routes.add(new RouteDefinition(method, normalizedPattern, handler));
        return this;
    }

    public CompletionStage<HttpResponse> dispatch(HttpRequest request) {
        AsyncMiniHandler handler = findHandler(request);
        if (handler == null) {
            return CompletableFuture.completedFuture(new HttpResponse()
                .status(404)
                .text("No route for " + request.method() + " " + request.path()));
        }

        try {
            CompletionStage<HttpResponse> stage = handler.handle(request);
            if (stage == null) {
                return CompletableFuture.failedFuture(new IllegalStateException("Async handler returned null stage"));
            }
            return stage;
        } catch (Exception exception) {
            return CompletableFuture.failedFuture(exception);
        }
    }

    MatchedRoute<AsyncMiniHandler> findRoute(HttpRequest request) {
        RouteDefinition route = routes.stream()
            .filter(candidate -> candidate.method() == request.method())
            .filter(candidate -> PathPatternMatcher.matches(candidate.pathPattern(), request.path()))
            .max(Comparator.comparingInt(candidate -> PathPatternMatcher.score(candidate.pathPattern(), request.path())))
            .orElse(null);
        if (route == null) {
            return null;
        }
        return new MatchedRoute<>(
            route.method(),
            route.pathPattern(),
            route.handler(),
            PathPatternMatcher.score(route.pathPattern(), request.path())
        );
    }

    AsyncMiniHandler findHandler(HttpRequest request) {
        MatchedRoute<AsyncMiniHandler> route = findRoute(request);
        return route == null ? null : route.handler();
    }

    private record RouteDefinition(HttpMethod method, String pathPattern, AsyncMiniHandler handler) {
    }
}
