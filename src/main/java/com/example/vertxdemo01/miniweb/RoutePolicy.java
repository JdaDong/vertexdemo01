package com.example.vertxdemo01.miniweb;

import java.util.concurrent.TimeUnit;

public final class RoutePolicy {

    private static final int MANAGEMENT_PRIORITY = 1_000;
    private static final RoutePolicy DEFAULT = new Builder().build();

    private final Integer maxInFlightRequests;
    private final Long requestTimeoutMillis;
    private final int priority;
    private final boolean bypassAdmissionControl;

    private RoutePolicy(Builder builder) {
        this.maxInFlightRequests = builder.maxInFlightRequests;
        this.requestTimeoutMillis = builder.requestTimeoutMillis;
        this.priority = builder.priority;
        this.bypassAdmissionControl = builder.bypassAdmissionControl;
    }

    public static RoutePolicy defaults() {
        return DEFAULT;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Integer maxInFlightRequests() {
        return maxInFlightRequests;
    }

    public Long requestTimeoutMillis() {
        return requestTimeoutMillis;
    }

    public int priority() {
        return priority;
    }

    public boolean bypassAdmissionControl() {
        return bypassAdmissionControl;
    }

    public static final class Builder {

        private Integer maxInFlightRequests;
        private Long requestTimeoutMillis;
        private int priority;
        private boolean bypassAdmissionControl;

        public Builder maxInFlightRequests(int maxInFlightRequests) {
            if (maxInFlightRequests < 1) {
                throw new IllegalArgumentException("maxInFlightRequests must be positive");
            }
            this.maxInFlightRequests = maxInFlightRequests;
            return this;
        }

        public Builder requestTimeout(long timeout, TimeUnit unit) {
            if (timeout < 1L) {
                throw new IllegalArgumentException("timeout must be positive");
            }
            if (unit == null) {
                throw new IllegalArgumentException("unit must not be null");
            }
            this.requestTimeoutMillis = Math.max(1L, unit.toMillis(timeout));
            return this;
        }

        public Builder priority(int priority) {
            this.priority = priority;
            return this;
        }

        public Builder bypassAdmissionControl(boolean bypassAdmissionControl) {
            this.bypassAdmissionControl = bypassAdmissionControl;
            return this;
        }

        public Builder managementEndpoint() {
            this.bypassAdmissionControl = true;
            if (this.priority < MANAGEMENT_PRIORITY) {
                this.priority = MANAGEMENT_PRIORITY;
            }
            return this;
        }

        public RoutePolicy build() {
            return new RoutePolicy(this);
        }
    }
}
