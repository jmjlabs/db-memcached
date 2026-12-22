package io.jmjlabs.memcached.cli;

import io.jmjlabs.memcached.MemcachedEngine;
import io.jmjlabs.memcached.demo.DemoEngine;
import io.jmjlabs.memcached.net.MemcachedTcpServer;
import java.io.IOException;
import java.util.concurrent.CountDownLatch;

public final class Main {
    private Main() {}

    public static void main(String[] args) {
        int port = 11211;
        long maxMegabytes = 64L;

        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            switch (a) {
                case "--demo", "-demo" -> {
                    System.out.print(DemoEngine.runCliDemo());
                    return;
                }
                case "-p", "--port" -> port = Integer.parseInt(args[++i]);
                case "-m", "--memory-mb" -> maxMegabytes = Long.parseLong(args[++i]);
                default -> {
                    System.err.println("db-memcached: unknown option " + a);
                    System.exit(2);
                }
            }
        }

        MemcachedEngine engine = new MemcachedEngine(maxMegabytes * 1024L * 1024L);
        CountDownLatch stop = new CountDownLatch(1);
        try (MemcachedTcpServer srv = new MemcachedTcpServer(port, engine)) {
            srv.start();
            System.out.println("db-memcached listening on 127.0.0.1:" + srv.port() + " (max " + maxMegabytes + " MiB)");
            Runtime.getRuntime().addShutdownHook(new Thread(stop::countDown));
            stop.await();
        } catch (IOException | InterruptedException ex) {
            System.err.println("db-memcached terminated: " + ex.getMessage());
            System.exit(1);
        }
    }
}
