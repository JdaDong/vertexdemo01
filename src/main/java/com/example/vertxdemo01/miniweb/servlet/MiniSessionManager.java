package com.example.vertxdemo01.miniweb.servlet;

import jakarta.servlet.ServletContext;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

final class MiniSessionManager {

    private final ServletContext servletContext;
    private final Map<String, MiniHttpSession> sessions = new ConcurrentHashMap<>();

    MiniSessionManager(ServletContext servletContext) {
        this.servletContext = servletContext;
    }

    MiniHttpSession createSession() {
        MiniHttpSession session = new MiniHttpSession(nextSessionId(), servletContext, this);
        sessions.put(session.currentId(), session);
        return session;
    }

    MiniHttpSession findSession(String sessionId) {
        MiniHttpSession session = validSession(sessionId);
        if (session == null) {
            return null;
        }
        session.markAccessedFromClient();
        return session;
    }

    boolean isValidSessionId(String sessionId) {
        return validSession(sessionId) != null;
    }

    String changeSessionId(MiniHttpSession session) {
        String oldId = session.currentId();
        String newId = nextSessionId();
        sessions.remove(oldId, session);
        session.changeIdInternal(newId);
        sessions.put(newId, session);
        return newId;
    }

    void removeSession(MiniHttpSession session) {
        sessions.remove(session.currentId(), session);
        session.invalidateInternal();
    }

    private MiniHttpSession validSession(String sessionId) {
        if (sessionId == null || sessionId.isBlank()) {
            return null;
        }

        MiniHttpSession session = sessions.get(sessionId);
        if (session == null) {
            return null;
        }
        if (session.isInvalidated() || session.isExpired(System.currentTimeMillis())) {
            sessions.remove(sessionId, session);
            session.invalidateInternal();
            return null;
        }
        return session;
    }

    private String nextSessionId() {
        return UUID.randomUUID().toString().replace("-", "");
    }
}
