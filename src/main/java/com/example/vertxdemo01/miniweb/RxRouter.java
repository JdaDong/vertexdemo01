package com.example.vertxdemo01.miniweb;

import io.reactivex.rxjava3.core.Single;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public final class RxRouter {

    private final List<RouteDefinition> routes = new CopyOnWriteArrayList<>();

    public RxRouter get(String path, RxMiniHandler handler) {
        return route(HttpMethod.GET, path, handler);
    }

    public RxRouter post(String path, RxMiniHandler handler) {
        return route(HttpMethod.POST, path, handler);
    }

    public RxRouter all(String path, RxMiniHandler handler) {
        for (HttpMethod method : HttpMethod.values()) {
            route(method, path, handler);
        }
        return this;
    }

    public RxRouter route(HttpMethod method, String pathPattern, RxMiniHandler handler) {
        String normalizedPattern = PathPatternMatcher.normalizePattern(pathPattern);
        routes.removeIf(route -> route.method() == method && route.pathPattern().equals(normalizedPattern));
        routes.add(new RouteDefinition(method, normalizedPattern, handler));
        return this;
    }

    public Single<HttpResponse> dispatch(HttpRequest request) {
        RouteDefinition route = routes.stream()
            .filter(candidate -> candidate.method() == request.method())
            .filter(candidate -> PathPatternMatcher.matches(candidate.pathPattern(), request.path()))
            .max(Comparator.comparingInt(candidate -> PathPatternMatcher.score(candidate.pathPattern(), request.path())))
            .orElse(null);

        if (route == null) {
            return Single.just(new HttpResponse()
                .status(404)
                .text("No route for " + request.method() + " " + request.path()));
        }

        try {
            Single<HttpResponse> single = route.handler().handle(request);
            if (single == null) {
                return Single.error(new IllegalStateException("Rx handler returned null Single"));
            }
            return single;
        } catch (Exception exception) {
            return Single.error(exception);
        }
    }

    private record RouteDefinition(HttpMethod method, String pathPattern, RxMiniHandler handler) {
    }
}
