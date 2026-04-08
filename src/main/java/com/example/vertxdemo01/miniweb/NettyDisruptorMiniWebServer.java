package com.example.vertxdemo01.miniweb;

import com.lmax.disruptor.BlockingWaitStrategy;
import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.EventTranslatorOneArg;
import com.lmax.disruptor.RingBuffer;
import com.lmax.disruptor.TimeoutException;
import com.lmax.disruptor.WorkHandler;
import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.dsl.ProducerType;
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
import io.netty.handler.codec.http.DefaultHttpContent;
import io.netty.handler.codec.http.DefaultHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.FullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpServerExpectContinueHandler;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.handler.codec.http.QueryStringDecoder;
import io.netty.util.AttributeKey;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

public final class NettyDisruptorMiniWebServer {

    private static final String SERVER_HEADER = "NettyDisruptorMiniWebServer/1.0";
    private static final String METRICS_PATH = "/metrics";
    private static final int MAX_CONTENT_LENGTH = 1024 * 1024;
    private static final int DEFAULT_RING_BUFFER_SIZE = 1024;
    private static final int PIPELINE_EVENT_HANDLER_COUNT = 4;
    private static final long STOP_TIMEOUT_SECONDS = 5;
    private static final int UNBOUNDED_MAX_IN_FLIGHT_REQUESTS = Integer.MAX_VALUE;
    private static final int CIRCUIT_BREAKER_DISABLED_THRESHOLD = Integer.MAX_VALUE;
    private static final long DEFAULT_CIRCUIT_BREAKER_OPEN_MILLIS = 1_000L;
    private static final long DEFAULT_BACKPRESSURE_COOLDOWN_MILLIS = 50L;
    private static final String REJECTION_REASON_RING_BUFFER_FULL = "ring_buffer_full";
    private static final String REJECTION_REASON_SERVER_STOPPING = "server_stopping";
    private static final String REJECTION_REASON_ADMISSION_LIMIT = "admission_limit";
    private static final String REJECTION_REASON_ROUTE_LIMIT = "route_limit";
    private static final String REJECTION_REASON_CIRCUIT_OPEN = "circuit_open";
    private static final AttributeKey<Deque<CompletableFuture<Void>>> WRITABILITY_WAITERS =
        AttributeKey.valueOf("miniweb.disruptor.writabilityWaiters");
    private static final AttributeKey<Boolean> BACKPRESSURE_PAUSED =
        AttributeKey.valueOf("miniweb.disruptor.backpressurePaused");
    private static final EventTranslatorOneArg<DisruptorRequestEvent, PublishedRequest> REQUEST_TRANSLATOR =
        (event, sequence, publishedRequest) -> event.load(sequence, publishedRequest);

    private final int configuredPort;
    private final int disruptorWorkerCount;
    private final int ringBufferSize;
    private final Router router = new Router();
    private final AsyncRouter asyncRouter = new AsyncRouter();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean acceptingRequests = new AtomicBoolean(false);
    private final AtomicBoolean stopping = new AtomicBoolean(false);
    private final AtomicInteger activeRequests = new AtomicInteger();
    private final ConcurrentHashMap<String, AtomicInteger> activeRequestsByRoute = new ConcurrentHashMap<>();
    private final MetricsCollector metrics = new MetricsCollector();
    private final MiniHandler metricsHandler = (request, response) -> response.body(renderMetrics(), "text/plain; charset=UTF-8");
    private final Object shutdownMonitor = new Object();
    private final CircuitBreaker circuitBreaker = new CircuitBreaker();
    private final List<FilterRegistration> filterRegistrations = new CopyOnWriteArrayList<>();
    private final List<InterceptorRegistration> interceptorRegistrations = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<RoutePolicyKey, RoutePolicy> routePolicies = new ConcurrentHashMap<>();

    private volatile int maxInFlightRequests = UNBOUNDED_MAX_IN_FLIGHT_REQUESTS;
    private volatile long gracefulShutdownTimeoutNanos = TimeUnit.SECONDS.toNanos(STOP_TIMEOUT_SECONDS);
    private volatile long requestTimeoutMillis = 0L;
    private volatile long backpressureCooldownMillis = DEFAULT_BACKPRESSURE_COOLDOWN_MILLIS;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private ExecutorService disruptorExecutor;
    private Disruptor<DisruptorRequestEvent> disruptor;
    private RingBuffer<DisruptorRequestEvent> ringBuffer;
    private Channel serverChannel;
    private int actualPort;

    public NettyDisruptorMiniWebServer(int port) {
        this(port, Math.max(16, Runtime.getRuntime().availableProcessors() * 4), DEFAULT_RING_BUFFER_SIZE);
    }

    public NettyDisruptorMiniWebServer(int port, int disruptorWorkerCount) {
        this(port, disruptorWorkerCount, DEFAULT_RING_BUFFER_SIZE);
    }

    public NettyDisruptorMiniWebServer(int port, int disruptorWorkerCount, int ringBufferSize) {
        if (disruptorWorkerCount < 1) {
            throw new IllegalArgumentException("disruptorWorkerCount must be positive");
        }
        if (ringBufferSize < 2 || (ringBufferSize & (ringBufferSize - 1)) != 0) {
            throw new IllegalArgumentException("ringBufferSize must be a power of two and at least 2");
        }
        this.configuredPort = port;
        this.disruptorWorkerCount = disruptorWorkerCount;
        this.ringBufferSize = ringBufferSize;
        this.actualPort = port;
    }

    public Router router() {
        return router;
    }

    public AsyncRouter asyncRouter() {
        return asyncRouter;
    }

    public int disruptorWorkerCount() {
        return disruptorWorkerCount;
    }

    public int ringBufferSize() {
        return ringBufferSize;
    }

    public int maxInFlightRequests() {
        return maxInFlightRequests;
    }

    public boolean isStopping() {
        return stopping.get();
    }

    public long gracefulShutdownTimeoutMillis() {
        return TimeUnit.NANOSECONDS.toMillis(gracefulShutdownTimeoutNanos);
    }

    public long requestTimeoutMillis() {
        return requestTimeoutMillis;
    }

    public long backpressureCooldownMillis() {
        return backpressureCooldownMillis;
    }

    public NettyDisruptorMiniWebServer maxInFlightRequests(int maxInFlightRequests) {
        if (maxInFlightRequests < 1) {
            throw new IllegalArgumentException("maxInFlightRequests must be positive");
        }
        this.maxInFlightRequests = maxInFlightRequests;
        return this;
    }

    public NettyDisruptorMiniWebServer gracefulShutdownTimeout(long timeout, TimeUnit unit) {
        if (timeout < 1L) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        if (unit == null) {
            throw new IllegalArgumentException("unit must not be null");
        }
        this.gracefulShutdownTimeoutNanos = unit.toNanos(timeout);
        return this;
    }

    public NettyDisruptorMiniWebServer requestTimeout(long timeout, TimeUnit unit) {
        if (timeout < 1L) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        if (unit == null) {
            throw new IllegalArgumentException("unit must not be null");
        }
        this.requestTimeoutMillis = Math.max(1L, unit.toMillis(timeout));
        return this;
    }

    public NettyDisruptorMiniWebServer backpressureCooldown(long timeout, TimeUnit unit) {
        if (timeout < 1L) {
            throw new IllegalArgumentException("timeout must be positive");
        }
        if (unit == null) {
            throw new IllegalArgumentException("unit must not be null");
        }
        this.backpressureCooldownMillis = Math.max(1L, unit.toMillis(timeout));
        return this;
    }

    public NettyDisruptorMiniWebServer circuitBreaker(int failureThreshold, long openMillis) {
        circuitBreaker.configure(failureThreshold, openMillis);
        return this;
    }

    public NettyDisruptorMiniWebServer addFilter(String pathPattern, MiniFilter filter) {
        if (filter == null) {
            throw new IllegalArgumentException("filter must not be null");
        }
        filterRegistrations.add(new FilterRegistration(PathPatternMatcher.normalizePattern(pathPattern), filter));
        return this;
    }

    public NettyDisruptorMiniWebServer addInterceptor(String pathPattern, MiniInterceptor interceptor) {
        if (interceptor == null) {
            throw new IllegalArgumentException("interceptor must not be null");
        }
        interceptorRegistrations.add(new InterceptorRegistration(PathPatternMatcher.normalizePattern(pathPattern), interceptor));
        return this;
    }

    public synchronized void start() throws IOException {
        if (running.get()) {
            return;
        }

        EventLoopGroup localBossGroup = new NioEventLoopGroup(1);
        EventLoopGroup localWorkerGroup = new NioEventLoopGroup();
        ExecutorService localDisruptorExecutor = Executors.newFixedThreadPool(
            disruptorWorkerCount + PIPELINE_EVENT_HANDLER_COUNT
        );
        Disruptor<DisruptorRequestEvent> localDisruptor = new Disruptor<>(
            DisruptorRequestEvent::new,
            ringBufferSize,
            localDisruptorExecutor,
            ProducerType.MULTI,
            new BlockingWaitStrategy()
        );
        localDisruptor
            .handleEventsWith(new AdmissionEventHandler())
            .then(new RouteEventHandler())
            .thenHandleEventsWithWorkerPool(createBusinessHandlers())
            .then(new AfterEventHandler())
            .then(new ResponseWriteEventHandler());

        Channel localServerChannel = null;
        try {
            RingBuffer<DisruptorRequestEvent> localRingBuffer = localDisruptor.start();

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

            localServerChannel = bootstrap.bind(configuredPort)
                .syncUninterruptibly()
                .channel();

            this.bossGroup = localBossGroup;
            this.workerGroup = localWorkerGroup;
            this.disruptorExecutor = localDisruptorExecutor;
            this.disruptor = localDisruptor;
            this.ringBuffer = localRingBuffer;
            this.serverChannel = localServerChannel;
            this.actualPort = ((InetSocketAddress) localServerChannel.localAddress()).getPort();
            stopping.set(false);
            acceptingRequests.set(true);
            running.set(true);
        } catch (Exception exception) {
            acceptingRequests.set(false);
            stopping.set(false);
            running.set(false);
            if (localServerChannel != null) {
                localServerChannel.close().syncUninterruptibly();
            }
            localDisruptor.halt();
            localDisruptorExecutor.shutdownNow();
            localBossGroup.shutdownGracefully().syncUninterruptibly();
            localWorkerGroup.shutdownGracefully().syncUninterruptibly();
            throw toIOException("Failed to start NettyDisruptorMiniWebServer", exception);
        }
    }

    public synchronized void stop() {
        if (!running.get()) {
            return;
        }

        acceptingRequests.set(false);
        stopping.set(true);

        Channel currentServerChannel = serverChannel;
        EventLoopGroup currentBossGroup = bossGroup;
        EventLoopGroup currentWorkerGroup = workerGroup;
        ExecutorService currentDisruptorExecutor = disruptorExecutor;
        Disruptor<DisruptorRequestEvent> currentDisruptor = disruptor;
        long shutdownDeadlineNanos = System.nanoTime() + gracefulShutdownTimeoutNanos;

        if (currentServerChannel != null) {
            currentServerChannel.close().syncUninterruptibly();
        }

        boolean drained = awaitActiveRequests(shutdownDeadlineNanos);
        running.set(false);

        if (currentDisruptor != null) {
            shutdownDisruptor(currentDisruptor, remainingShutdownNanos(shutdownDeadlineNanos), drained);
        }
        shutdownDisruptorExecutor(currentDisruptorExecutor, remainingShutdownNanos(shutdownDeadlineNanos));
        shutdownEventLoopGroup(currentBossGroup, remainingShutdownNanos(shutdownDeadlineNanos));
        shutdownEventLoopGroup(currentWorkerGroup, remainingShutdownNanos(shutdownDeadlineNanos));

        serverChannel = null;
        bossGroup = null;
        workerGroup = null;
        disruptorExecutor = null;
        disruptor = null;
        ringBuffer = null;
        actualPort = configuredPort;
        acceptingRequests.set(false);
        stopping.set(false);
    }

    public int port() {
        return actualPort;
    }

    @SuppressWarnings("unchecked")
    private WorkHandler<DisruptorRequestEvent>[] createBusinessHandlers() {
        WorkHandler<DisruptorRequestEvent>[] handlers = new WorkHandler[disruptorWorkerCount];
        for (int index = 0; index < disruptorWorkerCount; index++) {
            handlers[index] = new BusinessWorkHandler();
        }
        return handlers;
    }

    private void handleRequest(ChannelHandlerContext context, FullHttpRequest nettyRequest) {
        long requestStartNanos = System.nanoTime();
        boolean requestKeepAlive = HttpUtil.isKeepAlive(nettyRequest);
        HttpVersion responseVersion = nettyRequest.protocolVersion();
        metrics.recordIncomingRequest(requestKeepAlive);

        HttpRequest request;
        try {
            request = adaptRequest(nettyRequest);
        } catch (Exception requestException) {
            writeImmediateResponse(
                context,
                MiniHttpSupport.badRequest(SERVER_HEADER, requestException),
                false,
                responseVersion,
                requestStartNanos,
                null,
                null,
                null
            );
            return;
        }

        ResolvedRoute resolvedRoute = resolveRoute(request);
        metrics.recordRouteRequest(resolvedRoute.routeLabel());

        if (!acceptingRequests.get() && !bypassAdmissionControl(resolvedRoute)) {
            writeImmediateResponse(
                context,
                serviceUnavailableResponse("Server is gracefully shutting down", REJECTION_REASON_SERVER_STOPPING),
                false,
                responseVersion,
                requestStartNanos,
                REJECTION_REASON_SERVER_STOPPING,
                null,
                resolvedRoute.routeLabel()
            );
            return;
        }

        if (!bypassAdmissionControl(resolvedRoute)) {
            AdmissionDecision admissionDecision = evaluateAdmissionDecision(resolvedRoute);
            if (!admissionDecision.allowed()) {
                maybePauseChannelReads(context, admissionDecision.rejectionReason());
                writeImmediateResponse(
                    context,
                    serviceUnavailableResponse(admissionDecision.message(), admissionDecision.rejectionReason()),
                    false,
                    responseVersion,
                    requestStartNanos,
                    admissionDecision.rejectionReason(),
                    admissionDecision.retryAfterSeconds(),
                    resolvedRoute.routeLabel()
                );
                return;
            }
        }

        RingBuffer<DisruptorRequestEvent> currentRingBuffer = ringBuffer;
        if (currentRingBuffer == null) {
            writeImmediateResponse(
                context,
                serviceUnavailableResponse("Server is stopping", REJECTION_REASON_SERVER_STOPPING),
                false,
                responseVersion,
                requestStartNanos,
                REJECTION_REASON_SERVER_STOPPING,
                null,
                resolvedRoute.routeLabel()
            );
            return;
        }

        RequestCompletion completion = beginRequest(resolvedRoute.routeLabel());
        boolean published;
        try {
            published = currentRingBuffer.tryPublishEvent(
                REQUEST_TRANSLATOR,
                new PublishedRequest(context, request, completion, requestKeepAlive, responseVersion, resolvedRoute)
            );
        } catch (Exception publishException) {
            completion.finish();
            writeImmediateResponse(
                context,
                MiniHttpSupport.internalError(SERVER_HEADER, publishException),
                false,
                responseVersion,
                requestStartNanos,
                null,
                null,
                resolvedRoute.routeLabel()
            );
            return;
        }

        if (!published) {
            completion.finish();
            maybePauseChannelReads(context, REJECTION_REASON_RING_BUFFER_FULL);
            writeImmediateResponse(
                context,
                serviceUnavailableResponse("Ring buffer is full", REJECTION_REASON_RING_BUFFER_FULL),
                false,
                responseVersion,
                requestStartNanos,
                REJECTION_REASON_RING_BUFFER_FULL,
                null,
                resolvedRoute.routeLabel()
            );
            return;
        }

        metrics.recordPublishedRequest();
    }

    private AdmissionDecision evaluateAdmissionDecision() {
        if (maxInFlightRequests != UNBOUNDED_MAX_IN_FLIGHT_REQUESTS && activeRequests.get() >= maxInFlightRequests) {
            return AdmissionDecision.reject(REJECTION_REASON_ADMISSION_LIMIT, "Admission concurrency limit exceeded", null);
        }
        long remainingCircuitOpenMillis = circuitBreaker.remainingOpenMillis();
        if (remainingCircuitOpenMillis > 0L) {
            long retryAfterSeconds = Math.max(1L, (remainingCircuitOpenMillis + 999L) / 1_000L);
            return AdmissionDecision.reject(REJECTION_REASON_CIRCUIT_OPEN, "Circuit breaker is open", retryAfterSeconds);
        }
        return AdmissionDecision.allow();
    }

    private boolean bypassAdmissionControl(HttpRequest request) {
        return isMetricsRequest(request);
    }

    private HttpResponse serviceUnavailableResponse(String message, String rejectionReason) {
        HttpResponse response = newServerResponse()
            .status(503, "Service Unavailable")
            .text(message);
        if (rejectionReason != null && !rejectionReason.isBlank()) {
            response.header("X-Disruptor-Rejected-Reason", rejectionReason);
        }
        return response;
    }

    private HttpResponse notFoundResponse(HttpRequest request) {
        return newServerResponse()
            .status(404, "Not Found")
            .text("No route for " + request.method() + " " + request.path());
    }

    private HttpResponse timeoutResponse() {
        return newServerResponse()
            .status(504, "Gateway Timeout")
            .header("X-Disruptor-Timeout", "true")
            .text("Request timed out");
    }

    private HttpResponse newServerResponse() {
        return new HttpResponse().header("Server", SERVER_HEADER);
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

    private void writeImmediateResponse(ChannelHandlerContext context,
                                        HttpResponse response,
                                        boolean requestKeepAlive,
                                        HttpVersion responseVersion,
                                        long requestStartNanos,
                                        String rejectionReason,
                                        Long retryAfterSeconds,
                                        String routeLabel) {
        if (retryAfterSeconds != null && retryAfterSeconds > 0L) {
            response.header("Retry-After", String.valueOf(retryAfterSeconds));
        }
        if (routeLabel != null && !routeLabel.isBlank()) {
            response.header("X-Disruptor-Route", routeLabel);
        }
        if (rejectionReason != null) {
            metrics.recordRejectedRequest(routeLabel, rejectionReason);
        }
        metrics.recordResponse(routeLabel, response.statusCode(), System.nanoTime() - requestStartNanos);
        writeResponse(context, response, requestKeepAlive, responseVersion, null, routeLabel, requestStartNanos);
    }

    private void writeResponse(ChannelHandlerContext context,
                               HttpResponse response,
                               boolean requestKeepAlive,
                               HttpVersion responseVersion,
                               RequestCompletion completion,
                               String routeLabel,
                               long requestStartNanos) {
        if (context == null || !context.channel().isActive()) {
            if (completion != null) {
                completion.finish();
            }
            return;
        }

        if (response instanceof StreamingHttpResponse streamingResponse) {
            writeStreamingResponse(context, streamingResponse, requestKeepAlive, responseVersion, completion);
            return;
        }

        boolean keepAlive = requestKeepAlive;
        FullHttpResponse nettyResponse = new DefaultFullHttpResponse(
            responseVersion == null ? HttpVersion.HTTP_1_1 : responseVersion,
            HttpResponseStatus.valueOf(response.statusCode(), response.reasonPhrase()),
            Unpooled.wrappedBuffer(response.bodyBytesCopy())
        );

        applyResponseHeaders(nettyResponse, response, keepAlive, false);
        nettyResponse.headers().set(HttpHeaderNames.CONTENT_LENGTH, nettyResponse.content().readableBytes());

        ChannelFuture future = context.writeAndFlush(nettyResponse);
        future.addListener((ChannelFutureListener) result -> {
            if (!keepAlive || !result.isSuccess()) {
                result.channel().close();
            }
            if (completion != null) {
                completion.finish();
            }
        });
    }

    private void writeStreamingResponse(ChannelHandlerContext context,
                                        StreamingHttpResponse response,
                                        boolean requestKeepAlive,
                                        HttpVersion responseVersion,
                                        RequestCompletion completion,
                                        String routeLabel,
                                        long requestStartNanos) {
        if (!context.channel().isActive()) {
            if (completion != null) {
                completion.finish();
            }
            return;
        }

        boolean keepAlive = requestKeepAlive;
        DefaultHttpResponse responseHead = new DefaultHttpResponse(
            responseVersion == null ? HttpVersion.HTTP_1_1 : responseVersion,
            HttpResponseStatus.valueOf(response.statusCode(), response.reasonPhrase())
        );
        applyResponseHeaders(responseHead, response, keepAlive, true);
        responseHead.headers().set(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
        responseHead.headers().set("X-Disruptor-Streaming", "true");

        ChannelFuture headerFuture = context.writeAndFlush(responseHead);
        headerFuture.addListener((ChannelFutureListener) writeHeadResult -> {
            if (!writeHeadResult.isSuccess()) {
                failStreamingWrite(context, completion, writeHeadResult.cause());
                return;
            }
            startStreamingBody(context, response, keepAlive, completion, routeLabel, requestStartNanos);
        });
    }

    private void startStreamingBody(ChannelHandlerContext context,
                                    StreamingHttpResponse response,
                                    boolean requestKeepAlive,
                                    RequestCompletion completion,
                                    String routeLabel,
                                    long requestStartNanos) {
        CompletionStage<Void> bodyStage;
        try {
            bodyStage = response.bodyWriter().writeTo(new NettyStreamResponseWriter(context));
        } catch (Exception streamException) {
            failStreamingWrite(context, completion, streamException);
            return;
        }

        CompletionStage<Void> effectiveBodyStage = bodyStage == null ? CompletableFuture.completedFuture(null) : bodyStage;
        effectiveBodyStage.whenComplete((ignored, error) -> {
            try {
                context.executor().execute(() -> {
                    if (error != null) {
                        failStreamingWrite(context, completion, unwrap(error));
                        return;
                    }
                    if (!context.channel().isActive()) {
                        if (completion != null) {
                            completion.finish();
                        }
                        return;
                    }
                    ChannelFuture endFuture = context.writeAndFlush(LastHttpContent.EMPTY_LAST_CONTENT);
                    endFuture.addListener((ChannelFutureListener) endResult -> {
                        if (!requestKeepAlive || !endResult.isSuccess()) {
                            endResult.channel().close();
                        }
                        if (completion != null) {
                            completion.finish();
                        }
                    });
                });
            } catch (RejectedExecutionException rejectedException) {
                if (completion != null) {
                    completion.finish();
                }
            }
        });
    }

    private void failStreamingWrite(ChannelHandlerContext context, RequestCompletion completion, Throwable cause) {
        failWritabilityWaiters(context.channel(), cause == null
            ? new IllegalStateException("Streaming write failed")
            : cause);
        if (context.channel().isActive()) {
            context.channel().close();
        }
        if (completion != null) {
            completion.finish();
        }
    }

    private void applyResponseHeaders(io.netty.handler.codec.http.HttpResponse target,
                                      HttpResponse source,
                                      boolean keepAlive,
                                      boolean streaming) {
        source.headers().forEach((name, values) -> {
            if ("Connection".equalsIgnoreCase(name)
                || "Content-Length".equalsIgnoreCase(name)
                || "Transfer-Encoding".equalsIgnoreCase(name)) {
                return;
            }
            values.forEach(value -> target.headers().add(name, value));
        });
        if (keepAlive) {
            HttpUtil.setKeepAlive(target, true);
        } else {
            target.headers().set(HttpHeaderNames.CONNECTION, "close");
        }
        if (streaming) {
            target.headers().set(HttpHeaderNames.TRANSFER_ENCODING, "chunked");
        }
    }

    private void applyPipelineHeaders(DisruptorRequestEvent event, HttpResponse response) {
        applyPipelineHeaders(
            event.sequenceId,
            event.stageTrace(),
            event.stageElapsedTrace(),
            event.startNanos,
            event.rejectionReason,
            event.error,
            response
        );
    }

    private void applyPipelineHeaders(long sequenceId,
                                      String stageTrace,
                                      String stageElapsedTrace,
                                      long startNanos,
                                      String rejectionReason,
                                      Throwable error,
                                      HttpResponse response) {
        response.header("X-Disruptor-Sequence", String.valueOf(sequenceId));
        response.header("X-Disruptor-Stages", stageTrace == null ? "" : stageTrace);
        response.header("X-Disruptor-Stage-Elapsed-Micros", stageElapsedTrace == null ? "" : stageElapsedTrace);
        response.header(
            "X-Disruptor-Elapsed-Micros",
            String.valueOf(TimeUnit.NANOSECONDS.toMicros(System.nanoTime() - startNanos))
        );
        if (rejectionReason != null) {
            response.header("X-Disruptor-Rejected-Reason", rejectionReason);
        }
        if (error != null) {
            response.header("X-Disruptor-Error", error.getClass().getSimpleName());
        }
    }

    private boolean isMetricsRequest(HttpRequest request) {
        return request != null && request.method() == HttpMethod.GET && METRICS_PATH.equals(request.path());
    }

    private String renderMetrics() {
        RingBuffer<DisruptorRequestEvent> currentRingBuffer = ringBuffer;
        long ringBufferRemaining = currentRingBuffer == null ? ringBufferSize : currentRingBuffer.remainingCapacity();
        long ringBufferUsed = Math.max(0L, ringBufferSize - ringBufferRemaining);
        return metrics.render(
            activeRequests.get(),
            ringBufferSize,
            ringBufferUsed,
            ringBufferRemaining,
            maxInFlightRequests,
            circuitBreaker.snapshot(),
            acceptingRequests.get(),
            stopping.get(),
            gracefulShutdownTimeoutMillis()
        );
    }

    private List<MiniFilter> matchingFilters(HttpRequest request) {
        List<MiniFilter> matches = new ArrayList<>();
        for (FilterRegistration registration : filterRegistrations) {
            if (PathPatternMatcher.matches(registration.pathPattern(), request.path())) {
                matches.add(registration.filter());
            }
        }
        return matches;
    }

    private List<MiniInterceptor> matchingInterceptors(HttpRequest request) {
        List<MiniInterceptor> matches = new ArrayList<>();
        for (InterceptorRegistration registration : interceptorRegistrations) {
            if (PathPatternMatcher.matches(registration.pathPattern(), request.path())) {
                matches.add(registration.interceptor());
            }
        }
        return matches;
    }

    private RequestCompletion beginRequest(String routeLabel) {
        activeRequests.incrementAndGet();
        if (routeLabel != null && !routeLabel.isBlank()) {
            activeRequestsByRoute.computeIfAbsent(routeLabel, ignored -> new AtomicInteger()).incrementAndGet();
        }
        return new RequestCompletion(routeLabel);
    }

    private void requestCompleted(String routeLabel) {
        if (routeLabel != null && !routeLabel.isBlank()) {
            AtomicInteger routeCounter = activeRequestsByRoute.get(routeLabel);
            if (routeCounter != null && routeCounter.decrementAndGet() <= 0) {
                activeRequestsByRoute.remove(routeLabel, routeCounter);
            }
        }
        if (activeRequests.decrementAndGet() == 0) {
            synchronized (shutdownMonitor) {
                shutdownMonitor.notifyAll();
            }
        }
    }

    private boolean awaitActiveRequests(long deadlineNanos) {
        synchronized (shutdownMonitor) {
            while (activeRequests.get() > 0) {
                long remainingNanos = remainingShutdownNanos(deadlineNanos);
                if (remainingNanos <= 0L) {
                    return false;
                }
                try {
                    TimeUnit.NANOSECONDS.timedWait(shutdownMonitor, remainingNanos);
                } catch (InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
        }
        return true;
    }

    private long remainingShutdownNanos(long deadlineNanos) {
        return Math.max(0L, deadlineNanos - System.nanoTime());
    }

    private CompletionStage<HttpResponse> applyRequestTimeout(CompletionStage<HttpResponse> stage) {
        if (stage == null) {
            return CompletableFuture.failedFuture(new IllegalStateException("Async handler returned null stage"));
        }
        long timeoutMillis = requestTimeoutMillis;
        if (timeoutMillis <= 0L) {
            return stage;
        }
        return stage.toCompletableFuture().orTimeout(timeoutMillis, TimeUnit.MILLISECONDS);
    }

    private Throwable unwrap(Throwable error) {
        if (error instanceof CompletionException completionException && completionException.getCause() != null) {
            return completionException.getCause();
        }
        return error;
    }

    private HttpResponse ensureAsyncResponse(HttpResponse templateResponse, HttpResponse actualResponse) {
        HttpResponse response = actualResponse == null
            ? newServerResponse().status(204).body(new byte[0], null)
            : actualResponse;
        if (templateResponse == null) {
            return response;
        }

        if (response.statusCode() == 200 && templateResponse.statusCode() != 200) {
            response.status(templateResponse.statusCode(), templateResponse.reasonPhrase());
        }
        if (!response.streaming() && response.bodyBytesCopy().length == 0 && templateResponse.bodyBytesCopy().length > 0) {
            response.body(templateResponse.bodyBytesCopy());
        }
        templateResponse.headers().forEach((name, values) -> {
            if ("Content-Length".equalsIgnoreCase(name) || "Transfer-Encoding".equalsIgnoreCase(name)) {
                return;
            }
            if (!hasHeader(response, name)) {
                values.forEach(value -> response.addHeader(name, value));
            }
        });
        return response;
    }

    private boolean hasHeader(HttpResponse response, String headerName) {
        return response.headers().keySet().stream().anyMatch(name -> name.equalsIgnoreCase(headerName));
    }

    private void scheduleAsyncDispatch(DisruptorRequestEvent event) {
        if (event.asyncStage == null || event.context == null || event.completion == null) {
            return;
        }

        AsyncDispatchSnapshot snapshot = new AsyncDispatchSnapshot(
            event.sequenceId,
            event.context,
            event.request,
            event.completion,
            event.requestKeepAlive,
            event.responseVersion,
            event.startNanos,
            event.rejectionReason,
            event.stageTrace(),
            event.stageElapsedTrace(),
            event.asyncTemplateResponse,
            event.interceptorExecution,
            System.nanoTime()
        );

        event.asyncStage.whenComplete((response, error) -> {
            try {
                snapshot.context().executor().execute(() -> finalizeAsyncDispatch(snapshot, response, error));
            } catch (RejectedExecutionException rejectedException) {
                snapshot.completion().finish();
            }
        });
    }

    private void finalizeAsyncDispatch(AsyncDispatchSnapshot snapshot, HttpResponse response, Throwable error) {
        long asyncWaitNanos = Math.max(0L, System.nanoTime() - snapshot.asyncStartNanos());
        metrics.recordStage("async_wait", asyncWaitNanos);

        Throwable failure = error == null ? null : unwrap(error);
        HttpResponse finalResponse;
        long afterStartNanos = System.nanoTime();

        if (failure == null) {
            finalResponse = ensureAsyncResponse(snapshot.templateResponse(), response);
            try {
                snapshot.interceptorExecution().postHandle(snapshot.request(), finalResponse);
            } catch (Exception postHandleException) {
                failure = postHandleException;
                finalResponse = MiniHttpSupport.internalError(SERVER_HEADER, postHandleException);
            }
        } else if (failure instanceof java.util.concurrent.TimeoutException) {
            metrics.recordTimedOutRequest();
            finalResponse = timeoutResponse();
        } else {
            finalResponse = MiniHttpSupport.internalError(SERVER_HEADER, failure);
        }

        Throwable afterCompletionFailure = snapshot.interceptorExecution().afterCompletion(snapshot.request(), finalResponse, failure);
        if (failure == null && afterCompletionFailure != null) {
            failure = afterCompletionFailure;
            finalResponse = MiniHttpSupport.internalError(SERVER_HEADER, afterCompletionFailure);
        }

        long afterElapsedNanos = Math.max(0L, System.nanoTime() - afterStartNanos);
        metrics.recordStage("after", afterElapsedNanos);
        String stageTrace = appendStageName(appendStageName(snapshot.stageTrace(), "async_wait"), "after");
        String stageElapsedTrace = appendStageElapsed(
            appendStageElapsed(snapshot.stageElapsedTrace(), "async_wait", asyncWaitNanos),
            "after",
            afterElapsedNanos
        );
        applyPipelineHeaders(
            snapshot.sequenceId(),
            snapshot.routeLabel(),
            appendStageName(stageTrace, "write"),
            appendStageElapsed(stageElapsedTrace, "write", 0L),
            snapshot.startNanos(),
            snapshot.rejectionReason(),
            failure,
            finalResponse
        );

        circuitBreaker.recordOutcome(failure != null || finalResponse.statusCode() >= 500);
        metrics.recordResponse(snapshot.routeLabel(), finalResponse.statusCode(), System.nanoTime() - snapshot.startNanos());
        writeResponse(
            snapshot.context(),
            finalResponse,
            snapshot.requestKeepAlive(),
            snapshot.responseVersion(),
            snapshot.completion(),
            snapshot.routeLabel(),
            snapshot.startNanos()
        );
    }

    private String appendStageName(String existing, String stageName) {
        if (stageName == null || stageName.isBlank()) {
            return existing == null ? "" : existing;
        }
        if (existing == null || existing.isBlank()) {
            return stageName;
        }
        return existing + '>' + stageName;
    }

    private String appendStageElapsed(String existing, String stageName, long elapsedNanos) {
        String nextEntry = stageName + '=' + TimeUnit.NANOSECONDS.toMicros(Math.max(0L, elapsedNanos));
        if (existing == null || existing.isBlank()) {
            return nextEntry;
        }
        return existing + ',' + nextEntry;
    }

    private void maybePauseChannelReads(ChannelHandlerContext context, String rejectionReason) {
        if (context == null || rejectionReason == null) {
            return;
        }
        if (!REJECTION_REASON_RING_BUFFER_FULL.equals(rejectionReason)
            && !REJECTION_REASON_ADMISSION_LIMIT.equals(rejectionReason)) {
            return;
        }
        Channel channel = context.channel();
        if (channel == null || !channel.isActive()) {
            return;
        }
        try {
            channel.eventLoop().execute(() -> {
                channel.attr(BACKPRESSURE_PAUSED).set(Boolean.TRUE);
                setAutoRead(channel, false);
                metrics.recordChannelReadPause();
                channel.eventLoop().schedule(() -> releaseChannelBackpressure(channel), backpressureCooldownMillis, TimeUnit.MILLISECONDS);
            });
        } catch (RejectedExecutionException ignored) {
            // ignore while shutting down
        }
    }

    private void releaseChannelBackpressure(Channel channel) {
        if (channel == null) {
            return;
        }
        if (!Boolean.TRUE.equals(channel.attr(BACKPRESSURE_PAUSED).get())) {
            return;
        }
        channel.attr(BACKPRESSURE_PAUSED).set(Boolean.FALSE);
        if (channel.isActive()) {
            syncChannelReadability(channel);
        }
        metrics.recordChannelReadResume();
    }

    private void syncChannelReadability(Channel channel) {
        if (channel == null || !channel.isActive()) {
            return;
        }
        boolean pausedByBackpressure = Boolean.TRUE.equals(channel.attr(BACKPRESSURE_PAUSED).get());
        boolean shouldRead = acceptingRequests.get() && channel.isWritable() && !pausedByBackpressure;
        setAutoRead(channel, shouldRead);
        if (shouldRead) {
            channel.read();
            completeWritabilityWaiters(channel);
        }
    }

    private void setAutoRead(Channel channel, boolean autoRead) {
        if (channel.config().isAutoRead() != autoRead) {
            channel.config().setAutoRead(autoRead);
        }
    }

    private Deque<CompletableFuture<Void>> writabilityWaiters(Channel channel) {
        Deque<CompletableFuture<Void>> waiters = channel.attr(WRITABILITY_WAITERS).get();
        if (waiters == null) {
            waiters = new ArrayDeque<>();
            channel.attr(WRITABILITY_WAITERS).set(waiters);
        }
        return waiters;
    }

    private void completeWritabilityWaiters(Channel channel) {
        Deque<CompletableFuture<Void>> waiters = channel.attr(WRITABILITY_WAITERS).get();
        if (waiters == null) {
            return;
        }
        while (!waiters.isEmpty()) {
            waiters.pollFirst().complete(null);
        }
    }

    private void failWritabilityWaiters(Channel channel, Throwable cause) {
        Deque<CompletableFuture<Void>> waiters = channel.attr(WRITABILITY_WAITERS).get();
        if (waiters == null) {
            return;
        }
        Throwable actualCause = cause == null ? new IllegalStateException("Channel closed") : cause;
        while (!waiters.isEmpty()) {
            waiters.pollFirst().completeExceptionally(actualCause);
        }
    }

    private void shutdownDisruptor(Disruptor<DisruptorRequestEvent> currentDisruptor,
                                   long timeoutNanos,
                                   boolean drained) {
        if (!drained || timeoutNanos <= 0L) {
            currentDisruptor.halt();
            return;
        }
        try {
            currentDisruptor.shutdown(timeoutNanos, TimeUnit.NANOSECONDS);
        } catch (TimeoutException timeoutException) {
            currentDisruptor.halt();
        }
    }

    private void shutdownDisruptorExecutor(ExecutorService executor, long timeoutNanos) {
        if (executor == null) {
            return;
        }
        executor.shutdown();
        if (timeoutNanos <= 0L) {
            executor.shutdownNow();
            return;
        }
        try {
            if (!executor.awaitTermination(timeoutNanos, TimeUnit.NANOSECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException interruptedException) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private void shutdownEventLoopGroup(EventLoopGroup group, long timeoutNanos) {
        if (group == null) {
            return;
        }
        long effectiveTimeoutNanos = Math.max(0L, timeoutNanos);
        group.shutdownGracefully(0L, effectiveTimeoutNanos, TimeUnit.NANOSECONDS).syncUninterruptibly();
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
                long requestStartNanos = System.nanoTime();
                metrics.recordIncomingRequest(HttpUtil.isKeepAlive(request));
                writeImmediateResponse(
                    context,
                    serviceUnavailableResponse("Server is stopping", REJECTION_REASON_SERVER_STOPPING),
                    false,
                    request.protocolVersion(),
                    requestStartNanos,
                    REJECTION_REASON_SERVER_STOPPING,
                    null
                );
                return;
            }
            handleRequest(context, request);
        }

        @Override
        public void channelWritabilityChanged(ChannelHandlerContext context) throws Exception {
            syncChannelReadability(context.channel());
            if (context.channel().isWritable()) {
                completeWritabilityWaiters(context.channel());
            }
            super.channelWritabilityChanged(context);
        }

        @Override
        public void channelInactive(ChannelHandlerContext context) throws Exception {
            if (Boolean.TRUE.equals(context.channel().attr(BACKPRESSURE_PAUSED).get())) {
                context.channel().attr(BACKPRESSURE_PAUSED).set(Boolean.FALSE);
                metrics.recordChannelReadResume();
            }
            failWritabilityWaiters(context.channel(), new IOException("Channel became inactive"));
            super.channelInactive(context);
        }

        @Override
        public void exceptionCaught(ChannelHandlerContext context, Throwable cause) {
            failWritabilityWaiters(context.channel(), cause);
            if (context.channel().isActive()) {
                writeResponse(
                    context,
                    MiniHttpSupport.badRequest(SERVER_HEADER, new IOException(cause)),
                    false,
                    HttpVersion.HTTP_1_1,
                    null
                );
            } else {
                context.close();
            }
        }
    }

    private final class AdmissionEventHandler implements EventHandler<DisruptorRequestEvent> {

        @Override
        public void onEvent(DisruptorRequestEvent event, long sequence, boolean endOfBatch) {
            event.beginStage("admission");
            try {
                if (event.context == null || event.request == null || event.completion == null) {
                    event.response = serviceUnavailableResponse("Invalid request event", null);
                    event.requestKeepAlive = false;
                    return;
                }
                if (!running.get()) {
                    event.response = serviceUnavailableResponse("Server is stopping", REJECTION_REASON_SERVER_STOPPING);
                    event.rejectionReason = REJECTION_REASON_SERVER_STOPPING;
                    event.requestKeepAlive = false;
                    return;
                }
                if (!event.context.channel().isActive()) {
                    event.response = serviceUnavailableResponse("Channel is inactive", null);
                    event.requestKeepAlive = false;
                }
            } finally {
                metrics.recordStage("admission", event.finishStage());
            }
        }
    }

    private final class RouteEventHandler implements EventHandler<DisruptorRequestEvent> {

        @Override
        public void onEvent(DisruptorRequestEvent event, long sequence, boolean endOfBatch) {
            if (event.response != null || event.error != null || event.request == null) {
                return;
            }

            event.beginStage("route");
            try {
                ResolvedRoute resolvedRoute = event.resolvedRoute;
                if (resolvedRoute == null) {
                    event.response = notFoundResponse(event.request);
                    return;
                }
                event.routeLabel = resolvedRoute.routeLabel();
                event.routePolicy = resolvedRoute.policy();
                event.handler = resolvedRoute.handler();
                event.asyncHandler = resolvedRoute.asyncHandler();
                if (event.handler == null && event.asyncHandler == null) {
                    event.response = notFoundResponse(event.request);
                }
            } catch (Exception routeException) {
                event.error = routeException;
            } finally {
                metrics.recordStage("route", event.finishStage());
            }
        }
    }

    private final class BusinessWorkHandler implements WorkHandler<DisruptorRequestEvent> {

        @Override
        public void onEvent(DisruptorRequestEvent event) {
            if (event.response != null
                || event.error != null
                || event.request == null
                || (event.handler == null && event.asyncHandler == null)) {
                return;
            }

            boolean shouldScheduleAsyncDispatch = false;
            event.beginStage("business");
            try {
                HttpResponse response = newServerResponse();
                InterceptorExecution interceptorExecution = new InterceptorExecution(matchingInterceptors(event.request));
                event.interceptorExecution = interceptorExecution;
                event.businessInvoked = true;

                if (!interceptorExecution.preHandle(event.request, response)) {
                    if (response.statusCode() == 200 && response.bodyBytesCopy().length == 0) {
                        response.status(403, "Forbidden").text("Blocked by interceptor");
                    }
                    event.response = response;
                } else if (event.asyncHandler != null) {
                    AsyncServerFilterChain filterChain = new AsyncServerFilterChain(matchingFilters(event.request), event.asyncHandler);
                    filterChain.doFilter(event.request, response);
                    CompletionStage<HttpResponse> stage = filterChain.resultStage();
                    if (stage == null) {
                        interceptorExecution.postHandle(event.request, response);
                        event.response = response;
                    } else {
                        event.asyncTemplateResponse = response;
                        event.asyncStage = applyRequestTimeout(stage, event.routePolicy);
                        event.asyncDispatch = true;
                        shouldScheduleAsyncDispatch = true;
                    }
                } else {
                    new ServerFilterChain(matchingFilters(event.request), event.handler).doFilter(event.request, response);
                    interceptorExecution.postHandle(event.request, response);
                    event.response = response;
                }
            } catch (Exception handlerException) {
                event.error = handlerException;
            } finally {
                metrics.recordStage("business", event.finishStage());
            }

            if (shouldScheduleAsyncDispatch && event.error == null) {
                scheduleAsyncDispatch(event);
            }
        }
    }

    private final class AfterEventHandler implements EventHandler<DisruptorRequestEvent> {

        @Override
        public void onEvent(DisruptorRequestEvent event, long sequence, boolean endOfBatch) {
            if (event.asyncDispatch) {
                return;
            }

            event.beginStage("after");
            try {
                if (event.response == null) {
                    if (event.error != null) {
                        event.response = MiniHttpSupport.internalError(SERVER_HEADER, event.error);
                    } else if (event.request != null) {
                        event.response = notFoundResponse(event.request);
                    } else {
                        event.response = MiniHttpSupport.internalError(
                            SERVER_HEADER,
                            new IllegalStateException("Disruptor pipeline completed without request context")
                        );
                    }
                }

                Throwable afterCompletionFailure = event.invokeAfterCompletion();
                if (event.error == null && afterCompletionFailure != null) {
                    event.error = afterCompletionFailure;
                    event.response = MiniHttpSupport.internalError(SERVER_HEADER, afterCompletionFailure);
                }
            } finally {
                metrics.recordStage("after", event.finishStage());
            }
        }
    }

    private final class ResponseWriteEventHandler implements EventHandler<DisruptorRequestEvent> {

        @Override
        public void onEvent(DisruptorRequestEvent event, long sequence, boolean endOfBatch) {
            ChannelHandlerContext context = event.context;
            RequestCompletion completion = event.completion;

            if (context == null || completion == null) {
                event.clear();
                return;
            }

            if (event.asyncDispatch) {
                event.clear();
                return;
            }

            HttpResponse response = event.response;
            boolean requestKeepAlive = event.requestKeepAlive;
            HttpVersion responseVersion = event.responseVersion;
            String rejectionReason = event.rejectionReason;
            boolean businessInvoked = event.businessInvoked;
            Throwable error = event.error;

            event.beginStage("write");
            HttpResponse finalResponse = response != null
                ? response
                : MiniHttpSupport.internalError(
                    SERVER_HEADER,
                    new IllegalStateException("Disruptor pipeline completed without response")
                );
            metrics.recordStage("write", event.finishStage());
            applyPipelineHeaders(event, finalResponse);
            long elapsedNanos = System.nanoTime() - event.startNanos;

            if (rejectionReason != null) {
                metrics.recordRejectedRequest(event.routeLabel, rejectionReason);
            }
            if (businessInvoked) {
                circuitBreaker.recordOutcome(error != null || finalResponse.statusCode() >= 500);
            }

            try {
                context.executor().execute(() -> {
                    metrics.recordResponse(event.routeLabel, finalResponse.statusCode(), elapsedNanos);
                    writeResponse(context, finalResponse, requestKeepAlive, responseVersion, completion, event.routeLabel, event.startNanos);
                });
            } catch (RejectedExecutionException rejectedException) {
                completion.finish();
            } finally {
                event.clear();
            }
        }
    }

    private record PublishedRequest(ChannelHandlerContext context,
                                    HttpRequest request,
                                    RequestCompletion completion,
                                    boolean requestKeepAlive,
                                    HttpVersion responseVersion,
                                    ResolvedRoute resolvedRoute) {
    }

    private record FilterRegistration(String pathPattern, MiniFilter filter) {
    }

    private record InterceptorRegistration(String pathPattern, MiniInterceptor interceptor) {
    }

    private record AdmissionDecision(boolean allowed, String rejectionReason, String message, Long retryAfterSeconds) {

        private static AdmissionDecision allow() {
            return new AdmissionDecision(true, null, null, null);
        }

        private static AdmissionDecision reject(String rejectionReason, String message, Long retryAfterSeconds) {
            return new AdmissionDecision(false, rejectionReason, message, retryAfterSeconds);
        }
    }

    private record CircuitBreakerSnapshot(boolean open,
                                          long remainingOpenMillis,
                                          int consecutiveFailures,
                                          int failureThreshold,
                                          long openWindowMillis) {
    }

    private record AsyncDispatchSnapshot(long sequenceId,
                                         ChannelHandlerContext context,
                                         HttpRequest request,
                                         RequestCompletion completion,
                                         boolean requestKeepAlive,
                                         HttpVersion responseVersion,
                                         long startNanos,
                                         String routeLabel,
                                         String rejectionReason,
                                         String stageTrace,
                                         String stageElapsedTrace,
                                         HttpResponse templateResponse,
                                         InterceptorExecution interceptorExecution,
                                         long asyncStartNanos) {
    }

    private static final class DisruptorRequestEvent {

        private long sequenceId;
        private ChannelHandlerContext context;
        private HttpRequest request;
        private RequestCompletion completion;
        private boolean requestKeepAlive;
        private HttpVersion responseVersion;
        private MiniHandler handler;
        private AsyncMiniHandler asyncHandler;
        private HttpResponse response;
        private HttpResponse asyncTemplateResponse;
        private CompletionStage<HttpResponse> asyncStage;
        private Throwable error;
        private long startNanos;
        private long currentStageStartNanos;
        private String currentStageName;
        private String rejectionReason;
        private boolean businessInvoked;
        private boolean asyncDispatch;
        private InterceptorExecution interceptorExecution;
        private final StringBuilder stageTrace = new StringBuilder(64);
        private final StringBuilder stageElapsedTrace = new StringBuilder(128);

        private void load(long sequenceId, PublishedRequest publishedRequest) {
            this.sequenceId = sequenceId;
            this.context = publishedRequest.context();
            this.request = publishedRequest.request();
            this.completion = publishedRequest.completion();
            this.requestKeepAlive = publishedRequest.requestKeepAlive();
            this.responseVersion = publishedRequest.responseVersion();
            this.resolvedRoute = publishedRequest.resolvedRoute();
            this.routeLabel = resolvedRoute == null ? null : resolvedRoute.routeLabel();
            this.routePolicy = resolvedRoute == null ? RoutePolicy.defaults() : resolvedRoute.policy();
            this.handler = null;
            this.asyncHandler = null;
            this.response = null;
            this.asyncTemplateResponse = null;
            this.asyncStage = null;
            this.error = null;
            this.startNanos = System.nanoTime();
            this.currentStageStartNanos = 0L;
            this.currentStageName = null;
            this.rejectionReason = null;
            this.businessInvoked = false;
            this.asyncDispatch = false;
            this.interceptorExecution = null;
            this.stageTrace.setLength(0);
            this.stageElapsedTrace.setLength(0);
        }

        private void beginStage(String stage) {
            if (stageTrace.length() > 0) {
                stageTrace.append('>');
            }
            stageTrace.append(stage);
            currentStageName = stage;
            currentStageStartNanos = System.nanoTime();
        }

        private long finishStage() {
            if (currentStageName == null || currentStageStartNanos == 0L) {
                return 0L;
            }
            long elapsedNanos = System.nanoTime() - currentStageStartNanos;
            if (stageElapsedTrace.length() > 0) {
                stageElapsedTrace.append(',');
            }
            stageElapsedTrace
                .append(currentStageName)
                .append('=')
                .append(TimeUnit.NANOSECONDS.toMicros(elapsedNanos));
            currentStageName = null;
            currentStageStartNanos = 0L;
            return elapsedNanos;
        }

        private String stageTrace() {
            return stageTrace.toString();
        }

        private String stageElapsedTrace() {
            return stageElapsedTrace.toString();
        }

        private Throwable invokeAfterCompletion() {
            if (interceptorExecution == null || request == null || response == null) {
                return null;
            }
            return interceptorExecution.afterCompletion(request, response, error);
        }

        private void clear() {
            sequenceId = 0L;
            context = null;
            request = null;
            completion = null;
            requestKeepAlive = false;
            responseVersion = null;
            resolvedRoute = null;
            routeLabel = null;
            routePolicy = null;
            handler = null;
            asyncHandler = null;
            response = null;
            asyncTemplateResponse = null;
            asyncStage = null;
            error = null;
            startNanos = 0L;
            currentStageStartNanos = 0L;
            currentStageName = null;
            rejectionReason = null;
            businessInvoked = false;
            asyncDispatch = false;
            interceptorExecution = null;
            stageTrace.setLength(0);
            stageElapsedTrace.setLength(0);
        }
    }

    private static final class MetricsCollector {

        private static final String LABEL_SEPARATOR = "\u0001";

        private final LongAdder requestsTotal = new LongAdder();
        private final LongAdder publishedRequestsTotal = new LongAdder();
        private final LongAdder rejectedRequestsTotal = new LongAdder();
        private final LongAdder keepAliveRequestsTotal = new LongAdder();
        private final LongAdder timedOutRequestsTotal = new LongAdder();
        private final LongAdder channelReadPausedTotal = new LongAdder();
        private final LongAdder channelReadResumedTotal = new LongAdder();
        private final LongAdder responses1xx = new LongAdder();
        private final LongAdder responses2xx = new LongAdder();
        private final LongAdder responses3xx = new LongAdder();
        private final LongAdder responses4xx = new LongAdder();
        private final LongAdder responses5xx = new LongAdder();
        private final LongAdder responsesOther = new LongAdder();
        private final LongAdder totalResponseElapsedNanos = new LongAdder();
        private final AtomicLong maxResponseElapsedMicros = new AtomicLong();
        private final ConcurrentHashMap<String, StageMetric> stageMetrics = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, LongAdder> rejectionReasonMetrics = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<Integer, LongAdder> responsesByStatus = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, LongAdder> routeRequests = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, LongAdder> routeTimeouts = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, LongAdder> routeResponseMetrics = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, LongAdder> routeRejectionMetrics = new ConcurrentHashMap<>();
        private final ConcurrentHashMap<String, StageMetric> streamingFirstByteMetrics = new ConcurrentHashMap<>();

        private void recordIncomingRequest(boolean keepAliveRequest) {
            requestsTotal.increment();
            if (keepAliveRequest) {
                keepAliveRequestsTotal.increment();
            }
        }

        private void recordRouteRequest(String routeLabel) {
            if (routeLabel == null || routeLabel.isBlank()) {
                return;
            }
            routeRequests.computeIfAbsent(routeLabel, ignored -> new LongAdder()).increment();
        }

        private void recordPublishedRequest() {
            publishedRequestsTotal.increment();
        }

        private void recordRejectedRequest(String routeLabel, String reason) {
            rejectedRequestsTotal.increment();
            String metricReason = (reason == null || reason.isBlank()) ? "unknown" : reason;
            rejectionReasonMetrics.computeIfAbsent(metricReason, ignored -> new LongAdder()).increment();
            if (routeLabel != null && !routeLabel.isBlank()) {
                routeRejectionMetrics.computeIfAbsent(routeLabel + LABEL_SEPARATOR + metricReason, ignored -> new LongAdder())
                    .increment();
            }
        }

        private void recordTimedOutRequest(String routeLabel) {
            timedOutRequestsTotal.increment();
            if (routeLabel != null && !routeLabel.isBlank()) {
                routeTimeouts.computeIfAbsent(routeLabel, ignored -> new LongAdder()).increment();
            }
        }

        private void recordChannelReadPause() {
            channelReadPausedTotal.increment();
        }

        private void recordChannelReadResume() {
            channelReadResumedTotal.increment();
        }

        private void recordResponse(String routeLabel, int statusCode, long elapsedNanos) {
            long safeElapsedNanos = Math.max(0L, elapsedNanos);
            totalResponseElapsedNanos.add(safeElapsedNanos);
            updateMax(maxResponseElapsedMicros, TimeUnit.NANOSECONDS.toMicros(safeElapsedNanos));
            responsesByStatus.computeIfAbsent(statusCode, ignored -> new LongAdder()).increment();
            if (routeLabel != null && !routeLabel.isBlank()) {
                routeResponseMetrics.computeIfAbsent(routeLabel + LABEL_SEPARATOR + statusCode, ignored -> new LongAdder())
                    .increment();
            }
            switch (statusCode / 100) {
                case 1 -> responses1xx.increment();
                case 2 -> responses2xx.increment();
                case 3 -> responses3xx.increment();
                case 4 -> responses4xx.increment();
                case 5 -> responses5xx.increment();
                default -> responsesOther.increment();
            }
        }

        private void recordStreamingFirstByte(String routeLabel, long elapsedNanos) {
            if (routeLabel == null || routeLabel.isBlank() || elapsedNanos <= 0L) {
                return;
            }
            streamingFirstByteMetrics.computeIfAbsent(routeLabel, ignored -> new StageMetric()).record(elapsedNanos);
        }

        private void recordStage(String stage, long elapsedNanos) {
            if (stage == null || stage.isBlank() || elapsedNanos <= 0L) {
                return;
            }
            stageMetrics.computeIfAbsent(stage, ignored -> new StageMetric()).record(elapsedNanos);
        }

        private String render(int activeRequests,
                              int ringBufferSize,
                              long ringBufferUsed,
                              long ringBufferRemaining,
                              int maxInFlightRequests,
                              CircuitBreakerSnapshot circuitBreakerSnapshot,
                              boolean acceptingRequests,
                              boolean shutdownInProgress,
                              long gracefulShutdownTimeoutMillis) {
            long totalResponses = responses1xx.sum()
                + responses2xx.sum()
                + responses3xx.sum()
                + responses4xx.sum()
                + responses5xx.sum()
                + responsesOther.sum();
            long averageResponseMicros = totalResponses == 0L
                ? 0L
                : TimeUnit.NANOSECONDS.toMicros(totalResponseElapsedNanos.sum() / totalResponses);

            StringBuilder builder = new StringBuilder(4_200);
            builder.append("netty_disruptor_requests_total ").append(requestsTotal.sum()).append('\n');
            builder.append("netty_disruptor_requests_published_total ").append(publishedRequestsTotal.sum()).append('\n');
            builder.append("netty_disruptor_requests_rejected_total ").append(rejectedRequestsTotal.sum()).append('\n');
            builder.append("netty_disruptor_requests_keep_alive_total ").append(keepAliveRequestsTotal.sum()).append('\n');
            builder.append("netty_disruptor_requests_timed_out_total ").append(timedOutRequestsTotal.sum()).append('\n');
            builder.append("netty_disruptor_backpressure_read_paused_total ").append(channelReadPausedTotal.sum()).append('\n');
            builder.append("netty_disruptor_backpressure_read_resumed_total ").append(channelReadResumedTotal.sum()).append('\n');
            builder.append("netty_disruptor_requests_active ").append(activeRequests).append('\n');
            builder.append("netty_disruptor_ring_buffer_size ").append(ringBufferSize).append('\n');
            builder.append("netty_disruptor_ring_buffer_used ").append(ringBufferUsed).append('\n');
            builder.append("netty_disruptor_ring_buffer_remaining ").append(ringBufferRemaining).append('\n');
            builder.append("netty_disruptor_admission_max_inflight ")
                .append(maxInFlightRequests == UNBOUNDED_MAX_IN_FLIGHT_REQUESTS ? -1 : maxInFlightRequests)
                .append('\n');
            builder.append("netty_disruptor_shutdown_accepting_requests ")
                .append(acceptingRequests ? 1 : 0)
                .append('\n');
            builder.append("netty_disruptor_shutdown_in_progress ")
                .append(shutdownInProgress ? 1 : 0)
                .append('\n');
            builder.append("netty_disruptor_shutdown_graceful_timeout_millis ")
                .append(gracefulShutdownTimeoutMillis)
                .append('\n');
            builder.append("netty_disruptor_shutdown_draining_requests ")
                .append(shutdownInProgress ? activeRequests : 0)
                .append('\n');
            builder.append("netty_disruptor_circuit_breaker_open ")
                .append(circuitBreakerSnapshot.open() ? 1 : 0)
                .append('\n');
            builder.append("netty_disruptor_circuit_breaker_remaining_open_millis ")
                .append(circuitBreakerSnapshot.remainingOpenMillis())
                .append('\n');
            builder.append("netty_disruptor_circuit_breaker_consecutive_failures ")
                .append(circuitBreakerSnapshot.consecutiveFailures())
                .append('\n');
            builder.append("netty_disruptor_circuit_breaker_failure_threshold ")
                .append(circuitBreakerSnapshot.failureThreshold() == CIRCUIT_BREAKER_DISABLED_THRESHOLD
                    ? -1
                    : circuitBreakerSnapshot.failureThreshold())
                .append('\n');
            builder.append("netty_disruptor_circuit_breaker_open_window_millis ")
                .append(circuitBreakerSnapshot.openWindowMillis())
                .append('\n');
            appendStatusMetric(builder, "1xx", responses1xx.sum());
            appendStatusMetric(builder, "2xx", responses2xx.sum());
            appendStatusMetric(builder, "3xx", responses3xx.sum());
            appendStatusMetric(builder, "4xx", responses4xx.sum());
            appendStatusMetric(builder, "5xx", responses5xx.sum());
            appendStatusMetric(builder, "other", responsesOther.sum());
            appendStatusCodeMetrics(builder);
            appendRejectionReasonMetrics(builder);
            appendRouteRequestMetrics(builder);
            appendRouteResponseMetrics(builder);
            appendRouteRejectionMetrics(builder);
            appendRouteTimeoutMetrics(builder);
            appendStreamingFirstByteMetrics(builder);
            builder.append("netty_disruptor_response_elapsed_avg_micros ").append(averageResponseMicros).append('\n');
            builder.append("netty_disruptor_response_elapsed_max_micros ").append(maxResponseElapsedMicros.get()).append('\n');
            appendStageMetric(builder, "admission");
            appendStageMetric(builder, "route");
            appendStageMetric(builder, "business");
            appendStageMetric(builder, "async_wait");
            appendStageMetric(builder, "after");
            appendStageMetric(builder, "write");
            return builder.toString();
        }

        private void appendStatusMetric(StringBuilder builder, String family, long value) {
            builder.append("netty_disruptor_responses_total{status_family=\"")
                .append(family)
                .append("\"} ")
                .append(value)
                .append('\n');
        }

        private void appendStatusCodeMetrics(StringBuilder builder) {
            responsesByStatus.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> builder.append("netty_disruptor_responses_by_status_total{status=\"")
                    .append(entry.getKey())
                    .append("\"} ")
                    .append(entry.getValue().sum())
                    .append('\n'));
        }

        private void appendRejectionReasonMetrics(StringBuilder builder) {
            rejectionReasonMetrics.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> builder.append("netty_disruptor_admission_rejections_total{reason=\"")
                    .append(entry.getKey())
                    .append("\"} ")
                    .append(entry.getValue().sum())
                    .append('\n'));
        }

        private void appendRouteRequestMetrics(StringBuilder builder) {
            routeRequests.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> builder.append("netty_disruptor_route_requests_total{route=\"")
                    .append(escapeLabelValue(entry.getKey()))
                    .append("\"} ")
                    .append(entry.getValue().sum())
                    .append('\n'));
        }

        private void appendRouteResponseMetrics(StringBuilder builder) {
            routeResponseMetrics.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> {
                    String[] labels = splitCompositeKey(entry.getKey());
                    builder.append("netty_disruptor_route_responses_total{route=\"")
                        .append(escapeLabelValue(labels[0]))
                        .append("\",status=\"")
                        .append(escapeLabelValue(labels[1]))
                        .append("\"} ")
                        .append(entry.getValue().sum())
                        .append('\n');
                });
        }

        private void appendRouteRejectionMetrics(StringBuilder builder) {
            routeRejectionMetrics.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> {
                    String[] labels = splitCompositeKey(entry.getKey());
                    builder.append("netty_disruptor_route_rejections_total{route=\"")
                        .append(escapeLabelValue(labels[0]))
                        .append("\",reason=\"")
                        .append(escapeLabelValue(labels[1]))
                        .append("\"} ")
                        .append(entry.getValue().sum())
                        .append('\n');
                });
        }

        private void appendRouteTimeoutMetrics(StringBuilder builder) {
            routeTimeouts.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> builder.append("netty_disruptor_route_timeouts_total{route=\"")
                    .append(escapeLabelValue(entry.getKey()))
                    .append("\"} ")
                    .append(entry.getValue().sum())
                    .append('\n'));
        }

        private void appendStreamingFirstByteMetrics(StringBuilder builder) {
            streamingFirstByteMetrics.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .forEach(entry -> {
                    StageMetric metric = entry.getValue();
                    long count = metric == null ? 0L : metric.count.sum();
                    long averageMicros = count == 0L ? 0L : TimeUnit.NANOSECONDS.toMicros(metric.totalElapsedNanos.sum() / count);
                    long maxMicros = metric == null ? 0L : metric.maxElapsedMicros.get();
                    String routeLabel = escapeLabelValue(entry.getKey());
                    builder.append("netty_disruptor_streaming_first_byte_count{route=\"")
                        .append(routeLabel)
                        .append("\"} ")
                        .append(count)
                        .append('\n');
                    builder.append("netty_disruptor_streaming_first_byte_avg_micros{route=\"")
                        .append(routeLabel)
                        .append("\"} ")
                        .append(averageMicros)
                        .append('\n');
                    builder.append("netty_disruptor_streaming_first_byte_max_micros{route=\"")
                        .append(routeLabel)
                        .append("\"} ")
                        .append(maxMicros)
                        .append('\n');
                });
        }

        private void appendStageMetric(StringBuilder builder, String stage) {
            StageMetric metric = stageMetrics.get(stage);
            long count = metric == null ? 0L : metric.count.sum();
            long averageMicros = count == 0L ? 0L : TimeUnit.NANOSECONDS.toMicros(metric.totalElapsedNanos.sum() / count);
            long maxMicros = metric == null ? 0L : metric.maxElapsedMicros.get();
            builder.append("netty_disruptor_stage_duration_count{stage=\"")
                .append(stage)
                .append("\"} ")
                .append(count)
                .append('\n');
            builder.append("netty_disruptor_stage_duration_avg_micros{stage=\"")
                .append(stage)
                .append("\"} ")
                .append(averageMicros)
                .append('\n');
            builder.append("netty_disruptor_stage_duration_max_micros{stage=\"")
                .append(stage)
                .append("\"} ")
                .append(maxMicros)
                .append('\n');
        }

        private String[] splitCompositeKey(String key) {
            int separatorIndex = key.indexOf(LABEL_SEPARATOR);
            if (separatorIndex < 0) {
                return new String[] {key, "unknown"};
            }
            return new String[] {
                key.substring(0, separatorIndex),
                key.substring(separatorIndex + LABEL_SEPARATOR.length())
            };
        }

        private String escapeLabelValue(String value) {
            return value.replace("\\", "\\\\").replace("\"", "\\\"");
        }

        private void updateMax(AtomicLong target, long candidate) {
            target.accumulateAndGet(candidate, Math::max);
        }
    }

    private static final class StageMetric {

        private final LongAdder count = new LongAdder();
        private final LongAdder totalElapsedNanos = new LongAdder();
        private final AtomicLong maxElapsedMicros = new AtomicLong();

        private void record(long elapsedNanos) {
            long safeElapsedNanos = Math.max(0L, elapsedNanos);
            count.increment();
            totalElapsedNanos.add(safeElapsedNanos);
            maxElapsedMicros.accumulateAndGet(TimeUnit.NANOSECONDS.toMicros(safeElapsedNanos), Math::max);
        }
    }

    private static final class ServerFilterChain implements MiniFilterChain {

        private final List<MiniFilter> filters;
        private final MiniHandler terminalHandler;
        private int index;

        private ServerFilterChain(List<MiniFilter> filters, MiniHandler terminalHandler) {
            this.filters = filters;
            this.terminalHandler = terminalHandler;
        }

        @Override
        public void doFilter(HttpRequest request, HttpResponse response) throws Exception {
            if (index < filters.size()) {
                filters.get(index++).doFilter(request, response, this);
                return;
            }
            terminalHandler.handle(request, response);
        }
    }

    private static final class AsyncServerFilterChain implements MiniFilterChain {

        private final List<MiniFilter> filters;
        private final AsyncMiniHandler terminalHandler;
        private int index;
        private CompletionStage<HttpResponse> resultStage;

        private AsyncServerFilterChain(List<MiniFilter> filters, AsyncMiniHandler terminalHandler) {
            this.filters = filters;
            this.terminalHandler = terminalHandler;
        }

        @Override
        public void doFilter(HttpRequest request, HttpResponse response) throws Exception {
            if (index < filters.size()) {
                filters.get(index++).doFilter(request, response, this);
                return;
            }
            resultStage = terminalHandler.handle(request);
        }

        private CompletionStage<HttpResponse> resultStage() {
            return resultStage;
        }
    }

    private static final class InterceptorExecution {

        private final List<MiniInterceptor> interceptors;
        private final List<MiniInterceptor> appliedInterceptors = new ArrayList<>();

        private InterceptorExecution(List<MiniInterceptor> interceptors) {
            this.interceptors = interceptors;
        }

        private boolean preHandle(HttpRequest request, HttpResponse response) throws Exception {
            for (MiniInterceptor interceptor : interceptors) {
                if (!interceptor.preHandle(request, response)) {
                    return false;
                }
                appliedInterceptors.add(interceptor);
            }
            return true;
        }

        private void postHandle(HttpRequest request, HttpResponse response) throws Exception {
            for (int index = appliedInterceptors.size() - 1; index >= 0; index--) {
                appliedInterceptors.get(index).postHandle(request, response);
            }
        }

        private Throwable afterCompletion(HttpRequest request, HttpResponse response, Throwable failure) {
            Throwable completionFailure = null;
            for (int index = appliedInterceptors.size() - 1; index >= 0; index--) {
                try {
                    appliedInterceptors.get(index).afterCompletion(request, response, failure);
                } catch (Exception exception) {
                    if (completionFailure == null) {
                        completionFailure = exception;
                    }
                }
            }
            return completionFailure;
        }
    }

    private final class CircuitBreaker {

        private final AtomicInteger consecutiveFailures = new AtomicInteger();
        private final AtomicLong openUntilNanos = new AtomicLong();

        private volatile int failureThreshold = CIRCUIT_BREAKER_DISABLED_THRESHOLD;
        private volatile long openWindowNanos = TimeUnit.MILLISECONDS.toNanos(DEFAULT_CIRCUIT_BREAKER_OPEN_MILLIS);

        private void configure(int failureThreshold, long openMillis) {
            if (failureThreshold < 1) {
                throw new IllegalArgumentException("failureThreshold must be positive");
            }
            if (openMillis < 1L) {
                throw new IllegalArgumentException("openMillis must be positive");
            }
            this.failureThreshold = failureThreshold;
            this.openWindowNanos = TimeUnit.MILLISECONDS.toNanos(openMillis);
            this.consecutiveFailures.set(0);
            this.openUntilNanos.set(0L);
        }

        private void recordOutcome(boolean failed) {
            if (failureThreshold == CIRCUIT_BREAKER_DISABLED_THRESHOLD) {
                return;
            }
            if (!failed) {
                consecutiveFailures.set(0);
                return;
            }
            int failures = consecutiveFailures.incrementAndGet();
            if (failures >= failureThreshold) {
                openUntilNanos.set(System.nanoTime() + openWindowNanos);
            }
        }

        private long remainingOpenMillis() {
            long openUntil = openUntilNanos.get();
            if (openUntil <= 0L) {
                return 0L;
            }
            long remainingNanos = openUntil - System.nanoTime();
            if (remainingNanos > 0L) {
                return Math.max(1L, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
            }
            if (openUntilNanos.compareAndSet(openUntil, 0L)) {
                consecutiveFailures.set(0);
            }
            return 0L;
        }

        private CircuitBreakerSnapshot snapshot() {
            long remainingOpenMillis = remainingOpenMillis();
            return new CircuitBreakerSnapshot(
                remainingOpenMillis > 0L,
                remainingOpenMillis,
                consecutiveFailures.get(),
                failureThreshold,
                TimeUnit.NANOSECONDS.toMillis(openWindowNanos)
            );
        }
    }

    private final class NettyStreamResponseWriter implements StreamResponseWriter {

        private final ChannelHandlerContext context;
        private final Object monitor = new Object();
        private CompletionStage<Void> tail = CompletableFuture.completedFuture(null);

        private NettyStreamResponseWriter(ChannelHandlerContext context) {
            this.context = context;
        }

        @Override
        public CompletionStage<Void> write(String chunk) {
            return write((chunk == null ? "" : chunk).getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public CompletionStage<Void> write(byte[] chunk) {
            CompletableFuture<Void> result = new CompletableFuture<>();
            byte[] safeChunk = chunk == null ? new byte[0] : chunk;
            synchronized (monitor) {
                tail = tail.thenCompose(ignored -> writeChunk(safeChunk));
                tail.whenComplete((ignored, error) -> {
                    if (error != null) {
                        result.completeExceptionally(unwrap(error));
                    } else {
                        result.complete(null);
                    }
                });
            }
            return result;
        }

        private CompletionStage<Void> writeChunk(byte[] chunk) {
            CompletableFuture<Void> future = new CompletableFuture<>();
            try {
                context.executor().execute(() -> {
                    if (!context.channel().isActive()) {
                        future.completeExceptionally(new IOException("Channel is inactive"));
                        return;
                    }
                    ChannelFuture writeFuture = context.writeAndFlush(new DefaultHttpContent(Unpooled.wrappedBuffer(chunk)));
                    writeFuture.addListener((ChannelFutureListener) result -> {
                        if (!result.isSuccess()) {
                            future.completeExceptionally(result.cause());
                            return;
                        }
                        if (firstByteRecorded.compareAndSet(false, true)) {
                            metrics.recordStreamingFirstByte(routeLabel, System.nanoTime() - requestStartNanos);
                        }
                        if (context.channel().isWritable()) {
                            future.complete(null);
                            return;
                        }
                        writabilityWaiters(context.channel()).addLast(future);
                    });
                });
            } catch (RejectedExecutionException rejectedException) {
                future.completeExceptionally(rejectedException);
            }
            return future;
        }
    }

    private final class RequestCompletion {

        private final String routeLabel;
        private final AtomicBoolean completed = new AtomicBoolean(false);

        private RequestCompletion(String routeLabel) {
            this.routeLabel = routeLabel;
        }

        private void finish() {
            if (completed.compareAndSet(false, true)) {
                NettyDisruptorMiniWebServer.this.requestCompleted(routeLabel);
            }
        }
    }
}
