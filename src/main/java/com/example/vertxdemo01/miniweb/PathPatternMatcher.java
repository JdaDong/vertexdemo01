package com.example.vertxdemo01.miniweb;

public final class PathPatternMatcher {

    private PathPatternMatcher() {
    }

    public static boolean matches(String pattern, String path) {
        return score(pattern, path) >= 0;
    }

    public static int score(String pattern, String path) {
        String normalizedPattern = normalizePattern(pattern);
        String normalizedPath = normalizePath(path);

        if (normalizedPattern.equals(normalizedPath)) {
            return 2_000_000 + normalizedPattern.length();
        }

        if (normalizedPattern.endsWith("/*")) {
            String prefix = normalizedPattern.substring(0, normalizedPattern.length() - 2);
            if (prefix.isEmpty()) {
                return 1_000_000;
            }
            if (normalizedPath.equals(prefix) || normalizedPath.startsWith(prefix + "/")) {
                return 1_000_000 + prefix.length();
            }
        }

        return -1;
    }

    public static String servletPath(String pattern, String path) {
        String normalizedPattern = normalizePattern(pattern);
        String normalizedPath = normalizePath(path);

        if (!matches(normalizedPattern, normalizedPath)) {
            return normalizedPath;
        }
        if (!normalizedPattern.endsWith("/*")) {
            return normalizedPattern;
        }

        String prefix = normalizedPattern.substring(0, normalizedPattern.length() - 2);
        return prefix;
    }

    public static String pathInfo(String pattern, String path) {
        String normalizedPattern = normalizePattern(pattern);
        String normalizedPath = normalizePath(path);

        if (!matches(normalizedPattern, normalizedPath) || !normalizedPattern.endsWith("/*")) {
            return null;
        }

        String prefix = normalizedPattern.substring(0, normalizedPattern.length() - 2);
        if (prefix.isEmpty()) {
            return "/".equals(normalizedPath) ? null : normalizedPath;
        }
        if (normalizedPath.equals(prefix)) {
            return null;
        }
        return normalizedPath.substring(prefix.length());
    }

    public static String normalizePattern(String value) {
        String normalized = ensureLeadingSlash(value);
        if ("/*".equals(normalized)) {
            return normalized;
        }
        if (normalized.endsWith("/*")) {
            String prefix = stripTrailingSlash(normalized.substring(0, normalized.length() - 2));
            if (prefix.isEmpty()) {
                return "/*";
            }
            return prefix + "/*";
        }
        return stripTrailingSlash(normalized);
    }

    public static String normalizePath(String value) {
        return stripTrailingSlash(ensureLeadingSlash(value));
    }

    private static String ensureLeadingSlash(String value) {
        if (value == null || value.isBlank()) {
            return "/";
        }
        return value.startsWith("/") ? value : "/" + value;
    }

    private static String stripTrailingSlash(String value) {
        String result = value;
        while (result.length() > 1 && result.endsWith("/")) {
            result = result.substring(0, result.length() - 1);
        }
        return result;
    }
}
