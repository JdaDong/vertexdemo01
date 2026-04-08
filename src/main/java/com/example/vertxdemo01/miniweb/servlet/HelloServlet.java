package com.example.vertxdemo01.miniweb.servlet;

import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpSession;
import java.io.IOException;
import java.util.stream.Collectors;

public class HelloServlet extends HttpServlet {

    @Override
    protected void doGet(HttpServletRequest request, HttpServletResponse response) throws IOException {
        String name = request.getParameter("name");
        if (name == null || name.isBlank()) {
            name = "Servlet";
        }

        HttpSession session = request.getSession();
        Integer visits = (Integer) session.getAttribute("visits");
        if (visits == null) {
            visits = 0;
        }
        visits++;
        session.setAttribute("visits", visits);

        response.setContentType("text/plain; charset=UTF-8");
        response.setHeader("X-Session-Visits", String.valueOf(visits));
        response.setHeader("X-Servlet-Path", request.getServletPath());
        if (request.getPathInfo() != null) {
            response.setHeader("X-Path-Info", request.getPathInfo());
        }
        response.getWriter().write("Hello, " + name + " from HttpServlet");
    }

    @Override
    protected void doPost(HttpServletRequest request, HttpServletResponse response) throws IOException {
        response.setContentType("text/plain; charset=UTF-8");
        response.setHeader("X-Servlet-Path", request.getServletPath());
        String body = request.getReader().lines().collect(Collectors.joining("\n"));
        response.getWriter().write("POST:" + body);
    }
}
