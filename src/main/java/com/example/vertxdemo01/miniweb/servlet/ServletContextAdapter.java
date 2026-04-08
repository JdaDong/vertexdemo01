package com.example.vertxdemo01.miniweb.servlet;

import jakarta.servlet.ServletContext;
import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class ServletContextAdapter {

    private ServletContextAdapter() {
    }

    public static ServletContext create(String contextPath) {
        Map<String, Object> attributes = new ConcurrentHashMap<>();

        return (ServletContext) Proxy.newProxyInstance(
            ServletContextAdapter.class.getClassLoader(),
            new Class<?>[]{ServletContext.class},
            (proxy, method, args) -> {
                String methodName = method.getName();
                switch (methodName) {
                    case "getContextPath":
                        return contextPath;
                    case "getAttribute":
                        return attributes.get((String) args[0]);
                    case "setAttribute":
                        attributes.put((String) args[0], args[1]);
                        return null;
                    case "removeAttribute":
                        attributes.remove((String) args[0]);
                        return null;
                    case "getAttributeNames":
                        return Collections.enumeration(attributes.keySet());
                    case "getMajorVersion":
                    case "getEffectiveMajorVersion":
                        return 6;
                    case "getMinorVersion":
                    case "getEffectiveMinorVersion":
                        return 0;
                    case "getServerInfo":
                        return "MiniServletContainer/1.0";
                    case "getServletContextName":
                        return "miniweb";
                    case "getClassLoader":
                        return ServletContextAdapter.class.getClassLoader();
                    case "log":
                        if (args != null && args.length > 0) {
                            System.out.println("[ServletContext] " + args[0]);
                        }
                        return null;
                    default:
                        return ServletAdapterSupport.defaultValue(method.getReturnType());
                }
            }
        );
    }
}
