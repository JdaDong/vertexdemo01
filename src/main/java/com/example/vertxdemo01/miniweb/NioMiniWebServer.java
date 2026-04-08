package com.example.vertxdemo01.miniweb;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedSelectorException;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class NioMiniWebServer {

    private static final String SERVER_HEADER = "NioMiniWebServer/1.0";

    private final int configuredPort;
    private final int workerPoolSize;
    private final Router router = new Router();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Queue<Runnable> selectorTasks = new ConcurrentLinkedQueue<>();

    private Selector selector;
    private ServerSocketChannel serverSocketChannel;
    private Thread selectorThread;
    private ExecutorService requestExecutor;
    private int actualPort;

    public NioMiniWebServer(int port) {
        this(port, Math.max(8, Runtime.getRuntime().availableProcessors() * 2));
    }

    public NioMiniWebServer(int port, int workerPoolSize) {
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

        Selector localSelector = Selector.open();
        ServerSocketChannel localServerSocketChannel = ServerSocketChannel.open();
        localServerSocketChannel.configureBlocking(false);
        localServerSocketChannel.bind(new InetSocketAddress(configuredPort));
        localServerSocketChannel.register(localSelector, SelectionKey.OP_ACCEPT);

        this.selector = localSelector;
        this.serverSocketChannel = localServerSocketChannel;
        this.requestExecutor = Executors.newFixedThreadPool(workerPoolSize);
        this.actualPort = ((InetSocketAddress) localServerSocketChannel.getLocalAddress()).getPort();
        running.set(true);

        selectorThread = new Thread(this::eventLoop, "nio-mini-web-server-selector");
        selectorThread.start();
    }

    public synchronized void stop() {
        if (!running.getAndSet(false)) {
            return;
        }

        actualPort = configuredPort;

        MiniHttpSupport.closeQuietly(serverSocketChannel);
        serverSocketChannel = null;

        Selector currentSelector = selector;
        selector = null;
        if (currentSelector != null) {
            currentSelector.wakeup();
            MiniHttpSupport.closeQuietly(currentSelector);
        }

        if (selectorThread != null) {
            selectorThread.interrupt();
            selectorThread = null;
        }

        if (requestExecutor != null) {
            requestExecutor.shutdownNow();
            requestExecutor = null;
        }
    }

    public int port() {
        return actualPort;
    }

    private void eventLoop() {
        try {
            while (running.get()) {
                Selector currentSelector = selector;
                if (currentSelector == null) {
                    return;
                }

                runSelectorTasks();
                currentSelector.select(500);
                runSelectorTasks();

                Iterator<SelectionKey> iterator = currentSelector.selectedKeys().iterator();
                while (iterator.hasNext()) {
                    SelectionKey key = iterator.next();
                    iterator.remove();

                    if (!key.isValid()) {
                        continue;
                    }
                    if (key.isAcceptable()) {
                        acceptConnection();
                        continue;
                    }
                    if (key.isReadable()) {
                        readConnection(key);
                    }
                    if (key.isValid() && key.isWritable()) {
                        writeConnection(key);
                    }
                }
            }
        } catch (ClosedSelectorException ignored) {
            // selector closed during shutdown
        } catch (IOException exception) {
            if (running.get()) {
                exception.printStackTrace(System.err);
            }
        } finally {
            closeAllKeys();
        }
    }

    private void acceptConnection() {
        ServerSocketChannel currentServerSocketChannel = serverSocketChannel;
        Selector currentSelector = selector;
        if (currentServerSocketChannel == null || currentSelector == null) {
            return;
        }

        try {
            SocketChannel clientChannel = currentServerSocketChannel.accept();
            if (clientChannel == null) {
                return;
            }
            clientChannel.configureBlocking(false);
            clientChannel.register(currentSelector, SelectionKey.OP_READ, new ConnectionState());
        } catch (IOException exception) {
            if (running.get()) {
                exception.printStackTrace(System.err);
            }
        }
    }

    private void readConnection(SelectionKey key) {
        SocketChannel channel = (SocketChannel) key.channel();
        ConnectionState state = (ConnectionState) key.attachment();

        try {
            while (true) {
                int readCount = channel.read(state.readBuffer);
                if (readCount > 0) {
                    state.readBuffer.flip();
                    state.requestBytes.append(state.readBuffer);
                    state.readBuffer.clear();

                    if (MiniHttpSupport.isRequestComplete(state.requestBytes.array(), state.requestBytes.size())) {
                        key.interestOps(0);
                        dispatchRequest(key, state);
                        return;
                    }
                    continue;
                }

                if (readCount == 0) {
                    return;
                }

                closeKey(key);
                return;
            }
        } catch (IOException exception) {
            closeKey(key);
        }
    }

    private void dispatchRequest(SelectionKey key, ConnectionState state) {
        try {
            requestExecutor.submit(() -> {
                HttpResponse response;
                try {
                    HttpRequest request = MiniHttpSupport.parseRequest(state.requestBytes.array(), state.requestBytes.size());
                    response = MiniHttpSupport.dispatch(router, request, SERVER_HEADER);
                } catch (Exception requestException) {
                    response = MiniHttpSupport.badRequest(SERVER_HEADER, requestException);
                }

                byte[] responseBytes = response.toBytes();
                selectorTasks.offer(() -> {
                    if (!key.isValid()) {
                        return;
                    }
                    state.responseBuffer = ByteBuffer.wrap(responseBytes);
                    key.interestOps(SelectionKey.OP_WRITE);
                });

                Selector currentSelector = selector;
                if (currentSelector != null) {
                    currentSelector.wakeup();
                }
            });
        } catch (RejectedExecutionException ignored) {
            closeKey(key);
        }
    }

    private void writeConnection(SelectionKey key) {
        SocketChannel channel = (SocketChannel) key.channel();
        ConnectionState state = (ConnectionState) key.attachment();
        if (state.responseBuffer == null) {
            closeKey(key);
            return;
        }

        try {
            channel.write(state.responseBuffer);
            if (!state.responseBuffer.hasRemaining()) {
                closeKey(key);
            }
        } catch (IOException exception) {
            closeKey(key);
        }
    }

    private void runSelectorTasks() {
        Runnable task;
        while ((task = selectorTasks.poll()) != null) {
            task.run();
        }
    }

    private void closeAllKeys() {
        try {
            Selector currentSelector = selector;
            if (currentSelector == null) {
                return;
            }
            for (SelectionKey key : new ArrayList<>(currentSelector.keys())) {
                closeKey(key);
            }
        } catch (ClosedSelectorException ignored) {
            // ignore
        }
    }

    private void closeKey(SelectionKey key) {
        if (key == null) {
            return;
        }
        MiniHttpSupport.closeQuietly(key.channel());
        key.cancel();
    }

    private static final class ConnectionState {

        private final ByteBuffer readBuffer = ByteBuffer.allocate(8 * 1024);
        private final RequestBytesAccumulator requestBytes = new RequestBytesAccumulator();
        private ByteBuffer responseBuffer;
    }
}
