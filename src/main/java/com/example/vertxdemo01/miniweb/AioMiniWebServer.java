package com.example.vertxdemo01.miniweb;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousChannelGroup;
import java.nio.channels.AsynchronousServerSocketChannel;
import java.nio.channels.AsynchronousSocketChannel;
import java.nio.channels.CompletionHandler;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public final class AioMiniWebServer {

    private static final String SERVER_HEADER = "AioMiniWebServer/1.0";

    private final int configuredPort;
    private final int workerPoolSize;
    private final Router router = new Router();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Set<AsynchronousSocketChannel> clientChannels = ConcurrentHashMap.newKeySet();

    private AsynchronousChannelGroup channelGroup;
    private AsynchronousServerSocketChannel serverSocketChannel;
    private ExecutorService requestExecutor;
    private int actualPort;

    public AioMiniWebServer(int port) {
        this(port, Math.max(8, Runtime.getRuntime().availableProcessors() * 2));
    }

    public AioMiniWebServer(int port, int workerPoolSize) {
        if (workerPoolSize < 1) {
            throw new IllegalArgumentException("workerPoolSize must be positive");
        }
        this.configuredPort = port;
        this.workerPoolSize = workerPoolSize;
        this.actualPort = port;
    }

    public Router router() {
        return router;
    }

    public int workerPoolSize() {
        return workerPoolSize;
    }

    public synchronized void start() throws IOException {
        if (running.get()) {
            return;
        }

        requestExecutor = Executors.newFixedThreadPool(workerPoolSize);
        channelGroup = AsynchronousChannelGroup.withFixedThreadPool(
            Math.max(4, Runtime.getRuntime().availableProcessors()),
            daemonThreadFactory("aio-mini-web-server-io")
        );
        serverSocketChannel = AsynchronousServerSocketChannel.open(channelGroup)
            .bind(new InetSocketAddress(configuredPort));
        actualPort = ((InetSocketAddress) serverSocketChannel.getLocalAddress()).getPort();
        running.set(true);
        acceptNext();
    }

    public synchronized void stop() {
        if (!running.getAndSet(false)) {
            return;
        }

        actualPort = configuredPort;

        MiniHttpSupport.closeQuietly(serverSocketChannel);
        serverSocketChannel = null;

        for (AsynchronousSocketChannel clientChannel : clientChannels) {
            MiniHttpSupport.closeQuietly(clientChannel);
        }
        clientChannels.clear();

        if (channelGroup != null) {
            try {
                channelGroup.shutdownNow();
                channelGroup.awaitTermination(2, TimeUnit.SECONDS);
            } catch (Exception ignored) {
                // ignore during shutdown
            }
            channelGroup = null;
        }

        if (requestExecutor != null) {
            requestExecutor.shutdownNow();
            requestExecutor = null;
        }
    }

    public int port() {
        return actualPort;
    }

    private void acceptNext() {
        AsynchronousServerSocketChannel currentServer = serverSocketChannel;
        if (currentServer == null) {
            return;
        }

        currentServer.accept(null, new CompletionHandler<AsynchronousSocketChannel, Void>() {
            @Override
            public void completed(AsynchronousSocketChannel clientChannel, Void attachment) {
                if (running.get()) {
                    acceptNext();
                }
                if (!running.get()) {
                    MiniHttpSupport.closeQuietly(clientChannel);
                    return;
                }

                clientChannels.add(clientChannel);
                readConnection(new ConnectionState(clientChannel));
            }

            @Override
            public void failed(Throwable throwable, Void attachment) {
                if (running.get()) {
                    acceptNext();
                }
            }
        });
    }

    private void readConnection(ConnectionState state) {
        if (!running.get()) {
            closeClient(state.channel);
            return;
        }

        state.readBuffer.clear();
        state.channel.read(state.readBuffer, state, new CompletionHandler<Integer, ConnectionState>() {
            @Override
            public void completed(Integer readCount, ConnectionState attachment) {
                if (readCount == -1) {
                    closeClient(attachment.channel);
                    return;
                }

                attachment.readBuffer.flip();
                attachment.requestBytes.append(attachment.readBuffer);
                attachment.readBuffer.clear();

                if (MiniHttpSupport.isRequestComplete(attachment.requestBytes.array(), attachment.requestBytes.size())) {
                    dispatchRequest(attachment);
                    return;
                }
                readConnection(attachment);
            }

            @Override
            public void failed(Throwable throwable, ConnectionState attachment) {
                closeClient(attachment.channel);
            }
        });
    }

    private void dispatchRequest(ConnectionState state) {
        try {
            requestExecutor.submit(() -> {
                HttpResponse response;
                try {
                    HttpRequest request = MiniHttpSupport.parseRequest(state.requestBytes.array(), state.requestBytes.size());
                    response = MiniHttpSupport.dispatch(router, request, SERVER_HEADER);
                } catch (Exception requestException) {
                    response = MiniHttpSupport.badRequest(SERVER_HEADER, requestException);
                }

                state.responseBuffer = ByteBuffer.wrap(response.toBytes());
                writeConnection(state);
            });
        } catch (RejectedExecutionException ignored) {
            closeClient(state.channel);
        }
    }

    private void writeConnection(ConnectionState state) {
        state.channel.write(state.responseBuffer, state, new CompletionHandler<Integer, ConnectionState>() {
            @Override
            public void completed(Integer writtenCount, ConnectionState attachment) {
                if (attachment.responseBuffer.hasRemaining()) {
                    attachment.channel.write(attachment.responseBuffer, attachment, this);
                    return;
                }
                closeClient(attachment.channel);
            }

            @Override
            public void failed(Throwable throwable, ConnectionState attachment) {
                closeClient(attachment.channel);
            }
        });
    }

    private void closeClient(AsynchronousSocketChannel channel) {
        if (channel == null) {
            return;
        }
        clientChannels.remove(channel);
        MiniHttpSupport.closeQuietly(channel);
    }

    private ThreadFactory daemonThreadFactory(String prefix) {
        return runnable -> {
            Thread thread = new Thread(runnable, prefix + "-" + System.nanoTime());
            thread.setDaemon(true);
            return thread;
        };
    }

    private static final class ConnectionState {

        private final AsynchronousSocketChannel channel;
        private final ByteBuffer readBuffer = ByteBuffer.allocate(8 * 1024);
        private final RequestBytesAccumulator requestBytes = new RequestBytesAccumulator();
        private ByteBuffer responseBuffer;

        private ConnectionState(AsynchronousSocketChannel channel) {
            this.channel = channel;
        }
    }
}
