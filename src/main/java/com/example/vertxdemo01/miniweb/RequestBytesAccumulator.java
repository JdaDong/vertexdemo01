package com.example.vertxdemo01.miniweb;

import java.nio.ByteBuffer;
import java.util.Arrays;

final class RequestBytesAccumulator {

    private byte[] buffer;
    private int size;

    RequestBytesAccumulator() {
        this(8 * 1024);
    }

    RequestBytesAccumulator(int initialCapacity) {
        this.buffer = new byte[Math.max(512, initialCapacity)];
    }

    void append(byte[] source, int offset, int length) {
        if (length <= 0) {
            return;
        }
        ensureCapacity(size + length);
        System.arraycopy(source, offset, buffer, size, length);
        size += length;
    }

    void append(ByteBuffer source) {
        int length = source.remaining();
        if (length <= 0) {
            return;
        }
        ensureCapacity(size + length);
        source.get(buffer, size, length);
        size += length;
    }

    byte[] array() {
        return buffer;
    }

    int size() {
        return size;
    }

    byte[] copy() {
        return Arrays.copyOf(buffer, size);
    }

    private void ensureCapacity(int targetSize) {
        if (targetSize <= buffer.length) {
            return;
        }

        int newCapacity = buffer.length;
        while (newCapacity < targetSize) {
            newCapacity *= 2;
        }
        buffer = Arrays.copyOf(buffer, newCapacity);
    }
}
