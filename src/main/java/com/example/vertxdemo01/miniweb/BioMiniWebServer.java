package com.example.vertxdemo01.miniweb;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

public final class BioMiniWebServer {

    private static final String SERVER_HEADER = "BioMiniWebServer/1.0";

    private final int configuredPort;
    private final int workerPoolSize;
    private final Router router = new Router();
    private final AtomicBoolean running = new AtomicBoolean(false);

    private ServerSocket serverSocket;
    private Thread acceptThread;
    private ExecutorService requestExecutor;

    public BioMiniWebServer(int port) {
        this(port, Math.max(8, Runtime.getRuntime().availableProcessors() * 2));
    }

    public BioMiniWebServer(int port, int workerPoolSize) {
        if (workerPoolSize < 1) {
            throw new IllegalArgumentException("workerPoolSize must be positive");
        }
        this.configuredPort = port;
        this.workerPoolSize = workerPoolSize;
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

        ServerSocket localServerSocket = new ServerSocket(configuredPort);
        ExecutorService localExecutor = Executors.newFixedThreadPool(workerPoolSize);

        this.serverSocket = localServerSocket;
        this.requestExecutor = localExecutor;
        running.set(true);

        acceptThread = new Thread(this::acceptLoop, "bio-mini-web-server-acceptor");
        acceptThread.start();
    }

    public synchronized void stop() {
        if (!running.getAndSet(false)) {
            return;
        }

        MiniHttpSupport.closeQuietly(serverSocket);
        serverSocket = null;

        if (acceptThread != null) {
            acceptThread.interrupt();
            acceptThread = null;
        }

        if (requestExecutor != null) {
            requestExecutor.shutdownNow();
            requestExecutor = null;
        }
    }

    public int port() {
        return serverSocket == null ? configuredPort : serverSocket.getLocalPort();
    }

    private void acceptLoop() {
        while (running.get()) {
            try {
                Socket socket = serverSocket.accept();
                requestExecutor.submit(() -> handleConnection(socket));
            } catch (IOException exception) {
                if (running.get()) {
                    exception.printStackTrace(System.err);
                }
            }
        }
    }

    private void handleConnection(Socket socket) {
        try (socket; InputStream inputStream = socket.getInputStream(); OutputStream outputStream = socket.getOutputStream()) {
            HttpResponse response;
            try {
                HttpRequest request = MiniHttpSupport.readRequest(inputStream);
                response = MiniHttpSupport.dispatch(router, request, SERVER_HEADER);
            } catch (Exception requestException) {
                response = MiniHttpSupport.badRequest(SERVER_HEADER, requestException);
            }

            outputStream.write(response.toBytes());
            outputStream.flush();
        } catch (Exception exception) {
            if (running.get()) {
                exception.printStackTrace(System.err);
            }
        }
    }
}
