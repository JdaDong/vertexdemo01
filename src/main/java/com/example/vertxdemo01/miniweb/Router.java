package com.example.vertxdemo01.miniweb;

import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public final class Router {

    private final List<RouteDefinition> routes = new CopyOnWriteArrayList<>();

    public Router get(String path, MiniHandler handler) {
        return route(HttpMethod.GET, path, handler);
    }

    public Router post(String path, MiniHandler handler) {
        return route(HttpMethod.POST, path, handler);
    }

    public Router all(String path, MiniHandler handler) {
        for (HttpMethod method : HttpMethod.values()) {
            route(method, path, handler);
        }
        return this;
    }

    public Router route(HttpMethod method, String pathPattern, MiniHandler handler) {
        String normalizedPattern = PathPatternMatcher.normalizePattern(pathPattern);
        routes.removeIf(route -> route.method() == method && route.pathPattern().equals(normalizedPattern));
        routes.add(new RouteDefinition(method, normalizedPattern, handler));
        return this;
    }

    public void dispatch(HttpRequest request, HttpResponse response) throws Exception {
        MatchedRoute<MiniHandler> route = findRoute(request);
        if (route == null) {
            response.status(404).text("No route for " + request.method() + " " + request.path());
            return;
        }
        route.handler().handle(request, response);
    }

    MatchedRoute<MiniHandler> findRoute(HttpRequest request) {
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

    MiniHandler findHandler(HttpRequest request) {
        MatchedRoute<MiniHandler> route = findRoute(request);
        return route == null ? null : route.handler();
    }

    private record RouteDefinition(HttpMethod method, String pathPattern, MiniHandler handler) {
    }
}
