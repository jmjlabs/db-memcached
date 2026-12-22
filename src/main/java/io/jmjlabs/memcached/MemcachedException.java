package io.jmjlabs.memcached;

public final class MemcachedException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public MemcachedException(String message) {
        super(message);
    }
}
