package com.example.vertxdemo01.miniweb;

import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpServerExpectContinueHandler;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.QueryStringDecoder;
import io.reactivex.rxjava3.core.Single;
import io.reactivex.rxjava3.disposables.CompositeDisposable;
import io.reactivex.rxjava3.schedulers.Schedulers;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public final class RxMiniWebServer {

    private static final String SERVER_HEADER = "RxMiniWebServer/1.0";
    private static final int MAX_CONTENT_LENGTH = 1024 * 1024;
    private static final long STOP_TIMEOUT_SECONDS = 5;

    private final int configuredPort;
    private final int workerPoolSize;
    private final RxRouter router = new RxRouter();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicInteger activeRequests = new AtomicInteger();
    private final Object shutdownMonitor = new Object();
    private final CompositeDisposable subscriptions = new CompositeDisposable();

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private ExecutorService requestExecutor;
    private Channel serverChannel;
    private int actualPort;

    public RxMiniWebServer(int port) {
        this(port, Math.max(16, Runtime.getRuntime().availableProcessors() * 4));
    }

    public RxMiniWebServer(int port, int workerPoolSize) {
        if (workerPoolSize < 1) {
            throw new IllegalArgumentException("workerPoolSize must be positive");
        }
        this.configuredPort = port;
        this.workerPoolSize = workerPoolSize;
        this.actualPort = port;
    }

    public RxRouter router() {
        return router;
    }

    public int workerPoolSize() {
        return workerPoolSize;
    }

    public synchronized void start() throws IOException {
        if (running.get()) {
            return;
        }

        EventLoopGroup localBossGroup = new NioEventLoopGroup(1);
        EventLoopGroup localWorkerGroup = new NioEventLoopGroup();
        ExecutorService localRequestExecutor = Executors.newFixedThreadPool(workerPoolSize);

        try {
            ServerBootstrap bootstrap = new ServerBootstrap()
                .group(localBossGroup, localWorkerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 1024)
                .childOption(ChannelOption.SO_KEEPALIVE, false)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel channel) {
                        channel.pipeline()
                            .addLast(new HttpServerCodec())
                            .addLast(new HttpServerExpectContinueHandler())
                            .addLast(new HttpObjectAggregator(MAX_CONTENT_LENGTH))
                            .addLast(new RequestHandler());
                    }
                });

            Channel localServerChannel = bootstrap.bind(configuredPort)
                .syncUninterruptibly()
                .channel();

            this.bossGroup = localBossGroup;
            this.workerGroup = localWorkerGroup;
            this.requestExecutor = localRequestExecutor;
            this.serverChannel = localServerChannel;
            this.actualPort = ((InetSocketAddress) localServerChannel.localAddress()).getPort();
            running.set(true);
        } catch (Exception exception) {
            localRequestExecutor.shutdownNow();
            localBossGroup.shutdownGracefully().syncUninterruptibly();
            localWorkerGroup.shutdownGracefully().syncUninterruptibly();
            throw toIOException("Failed to start RxMiniWebServer", exception);
        }
    }

    public synchronized void stop() {
        if (!running.getAndSet(false)) {
            return;
        }

        Channel currentServerChannel = serverChannel;
        EventLoopGroup currentBossGroup = bossGroup;
        EventLoopGroup currentWorkerGroup = workerGroup;
        ExecutorService currentRequestExecutor = requestExecutor;

        serverChannel = null;
        bossGroup = null;
        workerGroup = null;
        requestExecutor = null;
        actualPort = configuredPort;

        subscriptions.clear();

        if (currentServerChannel != null) {
            currentServerChannel.close().syncUninterruptibly();
        }

        awaitActiveRequests();

        if (currentRequestExecutor != null) {
            currentRequestExecutor.shutdownNow();
        }
        shutdownEventLoopGroup(currentBossGroup);
        shutdownEventLoopGroup(currentWorkerGroup);
    }

    public int port() {
        return actualPort;
    }

    private void handleRequest(ChannelHandlerContext context, FullHttpRequest nettyRequest) {
        HttpRequest request;
        try {
            request = adaptRequest(nettyRequest);
        } catch (Exception requestException) {
            writeAndClose(context, MiniHttpSupport.badRequest(SERVER_HEADER, requestException));
            return;
        }

        RequestCompletion completion = beginRequest();
        Single<HttpResponse> responseSingle;
        try {
            responseSingle = router.dispatch(request)
                .subscribeOn(Schedulers.from(requestExecutor))
                .doFinally(completion::finish);
        } catch (RejectedExecutionException rejectedException) {
            completion.finish();
            writeAndClose(context, serviceUnavailableResponse());
            return;
        }

        subscriptions.add(responseSingle.subscribe(
            response -> context.executor().execute(() -> writeAndClose(context, ensureResponse(response))),
            error -> context.executor().execute(() -> writeAndClose(context, MiniHttpSupport.internalError(SERVER_HEADER, error)))
        ));
    }

    private HttpResponse ensureResponse(HttpResponse response) {
        if (response != null) {
            return response;
        }
        return new HttpResponse()
            .header("Server", SERVER_HEADER)
            .status(204)
            .body(new byte[0], null);
    }

    private HttpResponse serviceUnavailableResponse() {
        return new HttpResponse()
            .header("Server", SERVER_HEADER)
            .status(503, "Service Unavailable")
            .text("Server is stopping");
    }

    private HttpRequest adaptRequest(FullHttpRequest request) throws IOException {
        if (!request.decoderResult().isSuccess()) {
            throw new IOException("Invalid HTTP request");
        }

        String body = request.content().toString(StandardCharsets.UTF_8);
        Map<String, String> headers = new LinkedHashMap<>();
        request.headers().forEach(entry -> headers.put(entry.getKey(), entry.getValue()));

        QueryStringDecoder decoder = new QueryStringDecoder(request.uri(), StandardCharsets.UTF_8);
        String path = PathPatternMatcher.normalizePath(decoder.path());
        String queryString = queryStringOf(request.uri());
        Map<String, List<String>> parameters = new LinkedHashMap<>();
        decoder.parameters().forEach((key, values) -> parameters.put(key, new ArrayList<>(values)));

        String contentType = firstHeader(headers, "Content-Type");
        if (contentType != null && contentType.startsWith("application/x-www-form-urlencoded") && !body.isBlank()) {
            mergeParameters(parameters, parseParameters(body));
        }

        return new HttpRequest(
            HttpMethod.from(request.method().name()),
            request.uri(),
            path,
            queryString,
            httpVersionOf(request.protocolVersion()),
            headers,
            parameters,
            body
        );
    }

    private void writeAndClose(ChannelHandlerContext context, HttpResponse response) {
        if (!context.channel().isActive()) {
            return;
        }

        FullHttpResponse nettyResponse = new DefaultFullHttpResponse(
            HttpVersion.HTTP_1_1,
            HttpResponseStatus.valueOf(response.statusCode(), response.reasonPhrase()),
            Unpooled.wrappedBuffer(response.bodyBytesCopy())
        );

        response.headers().forEach((name, values) -> {
            if ("Connection".equalsIgnoreCase(name) || "Content-Length".equalsIgnoreCase(name)) {
                return;
            }
            values.forEach(value -> nettyResponse.headers().add(name, value));
        });
        nettyResponse.headers().set(HttpHeaderNames.CONTENT_LENGTH, nettyResponse.content().readableBytes());
        nettyResponse.headers().set(HttpHeaderNames.CONNECTION, "close");

        ChannelFuture future = context.writeAndFlush(nettyResponse);
        future.addListener(ChannelFutureListener.CLOSE);
    }

    private RequestCompletion beginRequest() {
        activeRequests.incrementAndGet();
        return new RequestCompletion();
    }

    private void requestCompleted() {
        if (activeRequests.decrementAndGet() == 0) {
            synchronized (shutdownMonitor) {
                shutdownMonitor.notifyAll();
            }
        }
    }

    private void awaitActiveRequests() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(STOP_TIMEOUT_SECONDS);
        synchronized (shutdownMonitor) {
            while (activeRequests.get() > 0) {
                long remainingNanos = deadline - System.nanoTime();
                if (remainingNanos <= 0) {
                    return;
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(shutdownMonitor, remainingNanos);
                } catch (InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    private void shutdownEventLoopGroup(EventLoopGroup group) {
        if (group == null) {
            return;
        }
        group.shutdownGracefully(0, STOP_TIMEOUT_SECONDS, TimeUnit.SECONDS).syncUninterruptibly();
    }

    private IOException toIOException(String message, Exception exception) {
        if (exception instanceof IOException ioException) {
            return ioException;
        }
        return new IOException(message, exception);
    }

    private String queryStringOf(String uri) {
        int index = uri.indexOf('?');
        if (index < 0 || index == uri.length() - 1) {
            return index < 0 ? null : "";
        }
        return uri.substring(index + 1);
    }

    private String httpVersionOf(HttpVersion version) {
        return version.text();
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
            String key = URLDecoder.decode(keyValue[0], StandardCharsets.UTF_8);
            String value = keyValue.length > 1 ? URLDecoder.decode(keyValue[1], StandardCharsets.UTF_8) : "";
            parameters.computeIfAbsent(key, ignored -> new ArrayList<>()).add(value);
        }
        return parameters;
    }

    private void mergeParameters(Map<String, List<String>> target, Map<String, List<String>> source) {
        source.forEach((key, values) -> target.computeIfAbsent(key, ignored -> new ArrayList<>()).addAll(values));
    }

    private final class RequestHandler extends SimpleChannelInboundHandler<FullHttpRequest> {

        @Override
        protected void channelRead0(ChannelHandlerContext context, FullHttpRequest request) {
            if (!running.get()) {
                writeAndClose(context, serviceUnavailableResponse());
                return;
            }
            handleRequest(context, request);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            if (context.channel().isActive()) {
                writeAndClose(context, MiniHttpSupport.badRequest(SERVER_HEADER, new IOException(cause)));
            } else {
                context.close();
            }
        }
    }

    private final class RequestCompletion {

        private final AtomicBoolean completed = new AtomicBoolean(false);

        private void finish() {
            if (completed.compareAndSet(false, true)) {
                RxMiniWebServer.this.requestCompleted();
            }
        }
    }
}
