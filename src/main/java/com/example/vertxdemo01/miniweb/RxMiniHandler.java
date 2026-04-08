package com.example.vertxdemo01.miniweb;

import io.reactivex.rxjava3.core.Single;

@FunctionalInterface
public interface RxMiniHandler {

    Single<HttpResponse> handle(HttpRequest request) throws Exception;
}
