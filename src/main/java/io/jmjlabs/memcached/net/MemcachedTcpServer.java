package io.jmjlabs.memcached.net;

import io.jmjlabs.memcached.MemcachedEngine;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

public final class MemcachedTcpServer implements AutoCloseable {
    private final MemcachedEngine engine;
    private final ServerSocket serverSocket;
    private final ExecutorService pool;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public MemcachedTcpServer(int port, MemcachedEngine engine) throws IOException {
        this.engine = engine;
        this.serverSocket = new ServerSocket();
        this.serverSocket.setReuseAddress(true);
        this.serverSocket.bind(new InetSocketAddress("127.0.0.1", port));
        this.pool = Executors.newVirtualThreadPerTaskExecutor();
    }

    public void start() {
        pool.submit(() -> {
            while (!closed.get()) {
                try {
                    Socket sock = serverSocket.accept();
                    sock.setTcpNoDelay(true);
                    pool.submit(() -> serveClient(sock));
                } catch (IOException ex) {
                    if (closed.get()) {
                        return;
                    }
                }
            }
        });
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    private void serveClient(Socket sock) {
        ByteArrayOutputStream scratch = new ByteArrayOutputStream(256);
        try (Socket s = sock;
                BufferedInputStream in = new BufferedInputStream(s.getInputStream(), 16384);
                BufferedOutputStream out = new BufferedOutputStream(s.getOutputStream(), 16384)) {
            while (!closed.get()) {
                scratch.reset();
                boolean cont = engine.processNextCommand(in, scratch);
                if (scratch.size() > 0) {
                    scratch.writeTo(out);
                    if (in.available() == 0) {
                        out.flush();
                    }
                }
                if (!cont) {
                    out.flush();
                    return;
                }
            }
        } catch (IOException ignored) {
            // client closed connection
        }
    }

    @Override
    public void close() throws IOException {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        serverSocket.close();
        pool.shutdownNow();
    }
}
