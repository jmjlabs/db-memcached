package io.jmjlabs.memcached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.jmjlabs.memcached.demo.DemoEngine;
import io.jmjlabs.memcached.net.MemcachedTcpServer;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class MemcachedServerTest {

    private static String runWire(MemcachedEngine eng, String cmds) {
        return new String(eng.processWireBatch(cmds.getBytes(StandardCharsets.UTF_8)), StandardCharsets.UTF_8);
    }

    @Test
    void enforcesCasOptimisticLockingIncrDecrClampingAndTtlExpiry() {
        AtomicLong clockSec = new AtomicLong(10_000L);
        MemcachedEngine eng = new MemcachedEngine(4096L, clockSec::get);

        assertEquals("STORED\r\n", runWire(eng, "set cfg 7 10 4\r\nv1.0\r\n"));
        assertEquals("NOT_STORED\r\n", runWire(eng, "add cfg 0 0 2\r\nv2\r\n"));
        assertEquals("STORED\r\n", runWire(eng, "append cfg 0 0 4\r\n-rc1\r\n"));

        // gets returns CAS token 2 (1 was initial set, 2 was append)
        String getsOut = runWire(eng, "gets cfg\r\n");
        assertEquals("VALUE cfg 7 8 2\r\nv1.0-rc1\r\nEND\r\n", getsOut);

        // Stale CAS token 1 must return EXISTS; matching CAS token 2 returns STORED!
        assertEquals("EXISTS\r\n", runWire(eng, "cas cfg 7 10 4 1\r\nfail\r\n"));
        assertEquals("STORED\r\n", runWire(eng, "cas cfg 7 10 4 2\r\npass\r\n"));

        // Counter incr/decr with underflow clamp at 0
        runWire(eng, "set cnt 0 0 2\r\n10\r\n");
        assertEquals("15\r\n", runWire(eng, "incr cnt 5\r\n"));
        assertEquals("0\r\n", runWire(eng, "decr cnt 999\r\n"));

        // Advance clock +15s -> cfg (exptime=10s) expires
        clockSec.addAndGet(15L);
        assertEquals("END\r\n", runWire(eng, "get cfg\r\n"));
    }

    @Test
    void evictsLeastRecentlyUsedEntriesUnderTightSlabByteBudget() {
        // Each small item takes Slab Class 1 (64B chunk); budget=192B holds at most 3 items!
        MemcachedEngine eng = new MemcachedEngine(192L);
        runWire(eng, "set k1 0 0 3\r\none\r\n");
        runWire(eng, "set k2 0 0 3\r\ntwo\r\n");
        runWire(eng, "set k3 0 0 5\r\nthree\r\n");

        // Touch k1 via get so k2 becomes the oldest LRU victim!
        assertTrue(runWire(eng, "get k1\r\n").contains("one"));
        runWire(eng, "set k4 0 0 4\r\nfour\r\n");

        assertEquals(1L, eng.evictionsCount());
        assertEquals("END\r\n", runWire(eng, "get k2\r\n"));
        assertTrue(runWire(eng, "get k1\r\n").contains("one"));
    }

    @Test
    void servesLiveVirtualThreadTcpConnections() throws Exception {
        try (MemcachedTcpServer srv = new MemcachedTcpServer(0, new MemcachedEngine(1024 * 1024))) {
            srv.start();
            try (Socket sock = new Socket("127.0.0.1", srv.port());
                    OutputStream out = sock.getOutputStream();
                    BufferedReader br = new BufferedReader(new InputStreamReader(sock.getInputStream(), StandardCharsets.UTF_8))) {
                out.write("set netkey 42 0 7\r\njmjlabs\r\nget netkey\r\nquit\r\n".getBytes(StandardCharsets.UTF_8));
                out.flush();

                assertEquals("STORED", br.readLine());
                assertEquals("VALUE netkey 42 7", br.readLine());
                assertEquals("jmjlabs", br.readLine());
                assertEquals("END", br.readLine());
            }
        }
    }

    @Test
    void demoEngineExecutesAndSerializesLruSnapshot() {
        DemoEngine eng = new DemoEngine();
        String json = eng.dispatchJson("{\"wire\":\"set a 0 0 2\\r\\nok\\r\\ngets a\\r\\n\",\"max_bytes\":\"256\"}");
        assertTrue(json.contains("\"ok\":true"));
        assertTrue(DemoEngine.runCliDemo().contains("EXISTS"));
    }
}
