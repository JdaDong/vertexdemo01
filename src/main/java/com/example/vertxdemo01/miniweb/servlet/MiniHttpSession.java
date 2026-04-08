package com.example.vertxdemo01.miniweb.servlet;

import jakarta.servlet.ServletContext;
import jakarta.servlet.http.HttpSession;
import java.util.Collections;
import java.util.Enumeration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

final class MiniHttpSession implements HttpSession {

    private final ServletContext servletContext;
    private final MiniSessionManager sessionManager;
    private final long creationTime = System.currentTimeMillis();
    private final Map<String, Object> attributes = new ConcurrentHashMap<>();

    private volatile String id;
    private volatile long lastAccessedTime = creationTime;
    private volatile int maxInactiveInterval = 1800;
    private volatile boolean invalidated;
    private volatile boolean isNew = true;

    MiniHttpSession(String id, ServletContext servletContext, MiniSessionManager sessionManager) {
        this.id = id;
        this.servletContext = servletContext;
        this.sessionManager = sessionManager;
    }

    @Override
    public long getCreationTime() {
        ensureValid();
        return creationTime;
    }

    @Override
    public String getId() {
        ensureValid();
        return id;
    }

    @Override
    public long getLastAccessedTime() {
        ensureValid();
        return lastAccessedTime;
    }

    @Override
    public ServletContext getServletContext() {
        ensureValid();
        return servletContext;
    }

    @Override
    public void setMaxInactiveInterval(int interval) {
        ensureValid();
        this.maxInactiveInterval = interval;
    }

    @Override
    public int getMaxInactiveInterval() {
        ensureValid();
        return maxInactiveInterval;
    }

    @Override
    public Object getAttribute(String name) {
        ensureValid();
        return attributes.get(name);
    }

    @Override
    public Enumeration<String> getAttributeNames() {
        ensureValid();
        return Collections.enumeration(attributes.keySet());
    }

    @Override
    public void setAttribute(String name, Object value) {
        ensureValid();
        if (value == null) {
            attributes.remove(name);
            return;
        }
        attributes.put(name, value);
    }

    @Override
    public void removeAttribute(String name) {
        ensureValid();
        attributes.remove(name);
    }

    @Override
    public void invalidate() {
        ensureValid();
        sessionManager.removeSession(this);
    }

    @Override
    public boolean isNew() {
        ensureValid();
        return isNew;
    }

    void markAccessedFromClient() {
        ensureValid();
        lastAccessedTime = System.currentTimeMillis();
        isNew = false;
    }

    void markAccessedInRequest() {
        ensureValid();
        lastAccessedTime = System.currentTimeMillis();
    }

    boolean isExpired(long now) {
        if (maxInactiveInterval < 0) {
            return false;
        }
        return now - lastAccessedTime > maxInactiveInterval * 1000L;
    }

    boolean isInvalidated() {
        return invalidated;
    }

    String currentId() {
        return id;
    }

    void changeIdInternal(String newId) {
        ensureValid();
        this.id = newId;
    }

    void invalidateInternal() {
        invalidated = true;
        attributes.clear();
    }

    private void ensureValid() {
        if (invalidated) {
            throw new IllegalStateException("Session is invalidated");
        }
    }
}
