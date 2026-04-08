package com.example.vertxdemo01.miniweb.servlet;

import com.example.vertxdemo01.miniweb.HttpRequest;
import com.example.vertxdemo01.miniweb.HttpResponse;
import com.example.vertxdemo01.miniweb.MiniWebServer;
import com.example.vertxdemo01.miniweb.PathPatternMatcher;
import com.example.vertxdemo01.miniweb.Router;
import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletContext;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

public final class MiniServletContainer {

    private final MiniWebServer server;
    private final ServletContext servletContext;
    private final MiniSessionManager sessionManager;
    private final List<ServletRegistration> servletRegistrations = new CopyOnWriteArrayList<>();
    private final List<FilterRegistration> filterRegistrations = new CopyOnWriteArrayList<>();

    public MiniServletContainer(int port) {
        this.server = new MiniWebServer(port);
        this.servletContext = ServletContextAdapter.create("");
        this.sessionManager = new MiniSessionManager(servletContext);
    }

    public Router router() {
        return server.router();
    }

    public MiniServletContainer addServlet(String pathPattern, HttpServlet servlet) throws ServletException {
        String normalizedPattern = PathPatternMatcher.normalizePattern(pathPattern);
        servlet.init(new SimpleServletConfig(servlet.getClass().getSimpleName(), servletContext));

        ServletRegistration registration = new ServletRegistration(normalizedPattern, servlet);
        servletRegistrations.add(registration);
        server.router().all(normalizedPattern, (request, response) -> serviceServlet(registration, request, response));
        return this;
    }

    public MiniServletContainer addFilter(String pathPattern, Filter filter) throws ServletException {
        String normalizedPattern = PathPatternMatcher.normalizePattern(pathPattern);
        filter.init(new SimpleFilterConfig(filter.getClass().getSimpleName(), servletContext));
        filterRegistrations.add(new FilterRegistration(normalizedPattern, filter));
        return this;
    }

    public void start() throws IOException {
        server.start();
    }

    public void stop() {
        for (int i = filterRegistrations.size() - 1; i >= 0; i--) {
            filterRegistrations.get(i).filter().destroy();
        }
        for (int i = servletRegistrations.size() - 1; i >= 0; i--) {
            servletRegistrations.get(i).servlet().destroy();
        }
        server.stop();
    }

    public int port() {
        return server.port();
    }

    private void serviceServlet(ServletRegistration registration, HttpRequest request, HttpResponse response) throws Exception {
        ServletResponseAdapter servletResponseAdapter = new ServletResponseAdapter(response);
        HttpServletRequest servletRequest = ServletRequestAdapter.adapt(
            request,
            servletContext,
            servletResponseAdapter,
            sessionManager,
            registration.pathPattern()
        );
        HttpServletResponse servletResponse = servletResponseAdapter.proxy();

        List<Filter> filters = filterRegistrations.stream()
            .filter(filterRegistration -> PathPatternMatcher.matches(filterRegistration.pathPattern(), request.path()))
            .map(FilterRegistration::filter)
            .toList();

        FilterChain chain = new MiniFilterChain(filters, (chainRequest, chainResponse) -> registration.servlet().service(chainRequest, chainResponse));
        chain.doFilter(servletRequest, servletResponse);
        servletResponseAdapter.commit();
    }

    private record ServletRegistration(String pathPattern, HttpServlet servlet) {
    }

    private record FilterRegistration(String pathPattern, Filter filter) {
    }

    @FunctionalInterface
    private interface TerminalServletInvoker {
        void invoke(HttpServletRequest request, HttpServletResponse response) throws IOException, ServletException;
    }

    private static final class MiniFilterChain implements FilterChain {

        private final List<Filter> filters;
        private final TerminalServletInvoker terminal;
        private int index;

        private MiniFilterChain(List<Filter> filters, TerminalServletInvoker terminal) {
            this.filters = filters;
            this.terminal = terminal;
        }

        @Override
        public void doFilter(ServletRequest request, ServletResponse response) throws IOException, ServletException {
            if (index < filters.size()) {
                filters.get(index++).doFilter(request, response, this);
                return;
            }
            terminal.invoke((HttpServletRequest) request, (HttpServletResponse) response);
        }
    }
}
