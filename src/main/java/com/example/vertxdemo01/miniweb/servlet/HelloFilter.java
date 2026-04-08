package com.example.vertxdemo01.miniweb.servlet;

import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;

public final class HelloFilter implements Filter {

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain) throws IOException, ServletException {
        request.setAttribute("filter.applied", Boolean.TRUE);
        ((HttpServletResponse) response).setHeader("X-Filter-Applied", "true");
        chain.doFilter(request, response);
    }
}
