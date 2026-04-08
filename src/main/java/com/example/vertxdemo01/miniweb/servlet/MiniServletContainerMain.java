package com.example.vertxdemo01.miniweb.servlet;

public final class MiniServletContainerMain {

    private MiniServletContainerMain() {
    }

    public static void main(String[] args) throws Exception {
        MiniServletContainer container = new MiniServletContainer(resolvePort());
        container.addFilter("/hello/*", new HelloFilter());
        container.addServlet("/hello/*", new HelloServlet());
        container.start();

        System.out.printf("Mini servlet container started on http://localhost:%d/hello and /hello/profile%n", container.port());
        Runtime.getRuntime().addShutdownHook(new Thread(container::stop, "mini-servlet-container-shutdown"));
    }

    private static int resolvePort() {
        String rawPort = System.getProperty("mini.servlet.port", System.getenv().getOrDefault("MINI_SERVLET_PORT", "9191"));
        return Integer.parseInt(rawPort);
    }
}
