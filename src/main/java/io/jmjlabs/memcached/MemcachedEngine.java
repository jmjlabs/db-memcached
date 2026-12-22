package io.jmjlabs.memcached;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.LongSupplier;

public final class MemcachedEngine {
    private static final int MAX_KEY_BYTES = 250;
    private static final int MAX_ITEM_BYTES = 1024 * 1024;
    private static final int[] SLAB_CLASSES = buildSlabClasses();

    public record ItemView(
            String key,
            long flags,
            int bytes,
            int slabClass,
            int slabChunkBytes,
            long casToken,
            long ttlSec,
            String preview
    ) {}

    private static final class Entry {
        final String key;
        long flags;
        byte[] data;
        int slabClass;
        int slabBytes;
        long expireAtSec; // 0 = never expires
        long casUnique;

        Entry(String key) {
            this.key = key;
        }
    }

    private final long maxMemoryBytes;
    private final LongSupplier clockSec;
    private final LinkedHashMap<String, Entry> lru = new LinkedHashMap<>(256, 0.75f, true);

    private long usedSlabBytes;
    private long nextCas = 1L;
    private long cmdGet;
    private long cmdSet;
    private long getHits;
    private long getMisses;
    private long casHits;
    private long casBadval;
    private long casMisses;
    private long evictions;

    public MemcachedEngine(long maxMemoryBytes) {
        this(maxMemoryBytes, () -> System.currentTimeMillis() / 1000L);
    }

    public MemcachedEngine(long maxMemoryBytes, LongSupplier clockSec) {
        this.maxMemoryBytes = maxMemoryBytes <= 0 ? 64L * 1024 * 1024 : maxMemoryBytes;
        this.clockSec = clockSec;
    }

    private static int[] buildSlabClasses() {
        List<Integer> sizes = new ArrayList<>();
        int sz = 64;
        while (sz < MAX_ITEM_BYTES) {
            sizes.add(sz);
            int next = (int) Math.ceil(sz * 1.25);
            sz = (next + 7) & ~7; // 8-byte aligned chunks
        }
        sizes.add(MAX_ITEM_BYTES);
        int[] arr = new int[sizes.size()];
        for (int i = 0; i < sizes.size(); i++) {
            arr[i] = sizes.get(i);
        }
        return arr;
    }

    public static int selectSlabClass(int payloadBytes) {
        int needed = Math.max(1, payloadBytes + 32); // 32B item metadata overhead
        for (int i = 0; i < SLAB_CLASSES.length; i++) {
            if (SLAB_CLASSES[i] >= needed) {
                return i + 1;
            }
        }
        return SLAB_CLASSES.length;
    }

    public static int slabChunkSize(int slabClassId) {
        return SLAB_CLASSES[Math.max(0, Math.min(SLAB_CLASSES.length - 1, slabClassId - 1))];
    }

    // Processes all complete Memcached ASCII wire commands available in rawTranscript.
    public synchronized byte[] processWireBatch(byte[] rawTranscript) {
        ByteArrayInputStream in = new ByteArrayInputStream(rawTranscript);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try {
            while (in.available() > 0) {
                boolean keepGoing = processNextCommand(in, out);
                if (!keepGoing) {
                    break;
                }
            }
        } catch (IOException ex) {
            writeAscii(out, "SERVER_ERROR " + ex.getMessage() + "\r\n");
        }
        return out.toByteArray();
    }

    // Processes one wire command from InputStream and writes response (unless noreply or quit) to out.
    // Returns false when client requested "quit" or stream reached clean EOF.
    public synchronized boolean processNextCommand(InputStream in, ByteArrayOutputStream out) throws IOException {
        String headerLine = readCrlfLine(in);
        if (headerLine == null) {
            return false;
        }
        String trimmed = headerLine.trim();
        if (trimmed.isEmpty()) {
            return true;
        }

        String[] parts = trimmed.split("\\s+");
        String cmd = parts[0].toLowerCase(Locale.ROOT);

        return switch (cmd) {
            case "set", "add", "replace", "append", "prepend", "cas" -> {
                handleStorageCommand(cmd, parts, in, out);
                yield true;
            }
            case "get", "gets" -> {
                handleRetrievalCommand("gets".equals(cmd), parts, out);
                yield true;
            }
            case "delete" -> {
                handleDelete(parts, out);
                yield true;
            }
            case "incr", "decr" -> {
                handleIncrDecr("incr".equals(cmd), parts, out);
                yield true;
            }
            case "touch" -> {
                handleTouch(parts, out);
                yield true;
            }
            case "flush_all" -> {
                boolean noreply = parts.length >= 2 && "noreply".equalsIgnoreCase(parts[parts.length - 1]);
                lru.clear();
                usedSlabBytes = 0L;
                if (!noreply) {
                    writeAscii(out, "OK\r\n");
                }
                yield true;
            }
            case "stats" -> {
                handleStats(parts, out);
                yield true;
            }
            case "version" -> {
                writeAscii(out, "VERSION 1.6.25-jmjlabs-java25\r\n");
                yield true;
            }
            case "quit" -> false;
            default -> {
                writeAscii(out, "ERROR\r\n");
                yield true;
            }
        };
    }

    private void handleStorageCommand(
            String cmd,
            String[] parts,
            InputStream in,
            ByteArrayOutputStream out
    ) throws IOException {
        boolean isCas = "cas".equals(cmd);
        int minArgs = isCas ? 6 : 5;
        int maxArgs = minArgs + 1;
        if (parts.length < minArgs || parts.length > maxArgs) {
            writeAscii(out, "CLIENT_ERROR bad command line format\r\n");
            return;
        }

        String key = parts[1];
        if (!isValidKey(key)) {
            writeAscii(out, "CLIENT_ERROR bad key syntax\r\n");
            return;
        }

        long flags;
        long exptime;
        int byteLen;
        long expectedCas = 0L;
        try {
            flags = parseUnsignedLong(parts[2]);
            exptime = Long.parseLong(parts[3]);
            byteLen = Integer.parseInt(parts[4]);
            if (isCas) {
                expectedCas = parseUnsignedLong(parts[5]);
            }
        } catch (NumberFormatException ex) {
            writeAscii(out, "CLIENT_ERROR bad numeric header field\r\n");
            return;
        }

        boolean noreply = (parts.length == maxArgs) && "noreply".equalsIgnoreCase(parts[parts.length - 1]);
        if (byteLen < 0 || byteLen > MAX_ITEM_BYTES) {
            writeAscii(out, "CLIENT_ERROR object too large for cache\r\n");
            return;
        }

        byte[] payload = in.readNBytes(byteLen);
        if (payload.length < byteLen) {
            throw new IOException("Truncated storage data block");
        }
        int r = in.read();
        int n = in.read();
        if (r != '\r' || n != '\n') {
            writeAscii(out, "CLIENT_ERROR bad data chunk\r\n");
            return;
        }

        cmdSet++;
        if (exptime < 0) {
            // Negative exptime immediately invalidates
            removeEntry(key);
            replyIfNeeded(out, noreply, "STORED\r\n");
            return;
        }

        Entry existing = getLiveEntry(key, false);

        switch (cmd) {
            case "add" -> {
                if (existing != null) {
                    replyIfNeeded(out, noreply, "NOT_STORED\r\n");
                    return;
                }
                storeValue(key, flags, normalizeExpiry(exptime), payload);
                replyIfNeeded(out, noreply, "STORED\r\n");
            }
            case "replace" -> {
                if (existing == null) {
                    replyIfNeeded(out, noreply, "NOT_STORED\r\n");
                    return;
                }
                storeValue(key, flags, normalizeExpiry(exptime), payload);
                replyIfNeeded(out, noreply, "STORED\r\n");
            }
            case "append", "prepend" -> {
                if (existing == null) {
                    replyIfNeeded(out, noreply, "NOT_STORED\r\n");
                    return;
                }
                int combinedLen = existing.data.length + payload.length;
                if (combinedLen > MAX_ITEM_BYTES) {
                    replyIfNeeded(out, noreply, "SERVER_ERROR object too large for cache\r\n");
                    return;
                }
                byte[] merged = new byte[combinedLen];
                if ("append".equals(cmd)) {
                    System.arraycopy(existing.data, 0, merged, 0, existing.data.length);
                    System.arraycopy(payload, 0, merged, existing.data.length, payload.length);
                } else {
                    System.arraycopy(payload, 0, merged, 0, payload.length);
                    System.arraycopy(existing.data, 0, merged, payload.length, existing.data.length);
                }
                storeValue(key, existing.flags, existing.expireAtSec, merged);
                replyIfNeeded(out, noreply, "STORED\r\n");
            }
            case "cas" -> {
                if (existing == null) {
                    casMisses++;
                    replyIfNeeded(out, noreply, "NOT_FOUND\r\n");
                    return;
                }
                if (existing.casUnique != expectedCas) {
                    casBadval++;
                    replyIfNeeded(out, noreply, "EXISTS\r\n");
                    return;
                }
                casHits++;
                storeValue(key, flags, normalizeExpiry(exptime), payload);
                replyIfNeeded(out, noreply, "STORED\r\n");
            }
            default -> { // "set"
                storeValue(key, flags, normalizeExpiry(exptime), payload);
                replyIfNeeded(out, noreply, "STORED\r\n");
            }
        }
    }

    private void handleRetrievalCommand(boolean withCas, String[] parts, ByteArrayOutputStream out) {
        if (parts.length < 2) {
            writeAscii(out, "CLIENT_ERROR missing key\r\n");
            return;
        }
        for (int i = 1; i < parts.length; i++) {
            cmdGet++;
            Entry e = getLiveEntry(parts[i], true);
            if (e == null) {
                getMisses++;
                continue;
            }
            getHits++;
            StringBuilder hdr = new StringBuilder("VALUE ")
                    .append(e.key).append(' ')
                    .append(e.flags).append(' ')
                    .append(e.data.length);
            if (withCas) {
                hdr.append(' ').append(e.casUnique);
            }
            hdr.append("\r\n");
            writeAscii(out, hdr.toString());
            out.write(e.data, 0, e.data.length);
            writeAscii(out, "\r\n");
        }
        writeAscii(out, "END\r\n");
    }

    private void handleDelete(String[] parts, ByteArrayOutputStream out) {
        if (parts.length < 2 || parts.length > 3) {
            writeAscii(out, "CLIENT_ERROR bad delete syntax\r\n");
            return;
        }
        boolean noreply = parts.length == 3 && "noreply".equalsIgnoreCase(parts[2]);
        Entry existing = getLiveEntry(parts[1], false);
        if (existing == null) {
            replyIfNeeded(out, noreply, "NOT_FOUND\r\n");
            return;
        }
        removeEntry(parts[1]);
        replyIfNeeded(out, noreply, "DELETED\r\n");
    }

    private void handleIncrDecr(boolean isIncr, String[] parts, ByteArrayOutputStream out) {
        if (parts.length < 3 || parts.length > 4) {
            writeAscii(out, "CLIENT_ERROR bad incr/decr syntax\r\n");
            return;
        }
        boolean noreply = parts.length == 4 && "noreply".equalsIgnoreCase(parts[3]);
        long delta;
        try {
            delta = parseUnsignedLong(parts[2]);
        } catch (NumberFormatException ex) {
            writeAscii(out, "CLIENT_ERROR invalid numeric delta argument\r\n");
            return;
        }

        Entry e = getLiveEntry(parts[1], true);
        if (e == null) {
            replyIfNeeded(out, noreply, "NOT_FOUND\r\n");
            return;
        }

        long current;
        try {
            current = parseUnsignedLong(new String(e.data, StandardCharsets.US_ASCII).trim());
        } catch (NumberFormatException ex) {
            writeAscii(out, "CLIENT_ERROR cannot increment or decrement non-numeric value\r\n");
            return;
        }

        long updated;
        if (isIncr) {
            updated = current + delta; // unsigned 64-bit wrap per Memcached spec
        } else {
            // Memcached decr clamps at 0 on underflow!
            updated = compareUnsigned(delta, current) >= 0 ? 0L : (current - delta);
        }

        String updatedStr = toUnsignedString(updated);
        storeValue(e.key, e.flags, e.expireAtSec, updatedStr.getBytes(StandardCharsets.US_ASCII));
        replyIfNeeded(out, noreply, updatedStr + "\r\n");
    }

    private void handleTouch(String[] parts, ByteArrayOutputStream out) {
        if (parts.length < 3 || parts.length > 4) {
            writeAscii(out, "CLIENT_ERROR bad touch syntax\r\n");
            return;
        }
        boolean noreply = parts.length == 4 && "noreply".equalsIgnoreCase(parts[3]);
        long exptime;
        try {
            exptime = Long.parseLong(parts[2]);
        } catch (NumberFormatException ex) {
            writeAscii(out, "CLIENT_ERROR invalid exptime\r\n");
            return;
        }

        Entry e = getLiveEntry(parts[1], true);
        if (e == null) {
            replyIfNeeded(out, noreply, "NOT_FOUND\r\n");
            return;
        }
        if (exptime < 0) {
            removeEntry(parts[1]);
        } else {
            e.expireAtSec = normalizeExpiry(exptime);
        }
        replyIfNeeded(out, noreply, "TOUCHED\r\n");
    }

    private void handleStats(String[] parts, ByteArrayOutputStream out) {
        purgeExpired();
        if (parts.length >= 2 && "slabs".equalsIgnoreCase(parts[1])) {
            Map<Integer, Integer> counts = new LinkedHashMap<>();
            for (Entry e : lru.values()) {
                counts.put(e.slabClass, counts.getOrDefault(e.slabClass, 0) + 1);
            }
            for (var kv : counts.entrySet()) {
                int cls = kv.getKey();
                writeAscii(out, "STAT " + cls + ":chunk_size " + slabChunkSize(cls) + "\r\n");
                writeAscii(out, "STAT " + cls + ":used_chunks " + kv.getValue() + "\r\n");
            }
            writeAscii(out, "STAT active_slabs " + counts.size() + "\r\nEND\r\n");
            return;
        }

        StringBuilder sb = new StringBuilder();
        sb.append("STAT curr_items ").append(lru.size()).append("\r\n");
        sb.append("STAT bytes ").append(usedSlabBytes).append("\r\n");
        sb.append("STAT limit_maxbytes ").append(maxMemoryBytes).append("\r\n");
        sb.append("STAT cmd_get ").append(cmdGet).append("\r\n");
        sb.append("STAT cmd_set ").append(cmdSet).append("\r\n");
        sb.append("STAT get_hits ").append(getHits).append("\r\n");
        sb.append("STAT get_misses ").append(getMisses).append("\r\n");
        sb.append("STAT cas_hits ").append(casHits).append("\r\n");
        sb.append("STAT cas_badval ").append(casBadval).append("\r\n");
        sb.append("STAT cas_misses ").append(casMisses).append("\r\n");
        sb.append("STAT evictions ").append(evictions).append("\r\n");
        sb.append("END\r\n");
        writeAscii(out, sb.toString());
    }

    private void storeValue(String key, long flags, long expireAtSec, byte[] data) {
        purgeExpired();
        int slabCls = selectSlabClass(data.length);
        int chunkBytes = slabChunkSize(slabCls);
        if (chunkBytes > maxMemoryBytes) {
            throw new MemcachedException("Item slab chunk exceeds total cache maxMemoryBytes");
        }

        removeEntry(key);

        // Evict LRU entries (oldest access first at head of LinkedHashMap) until new chunk fits!
        var it = lru.entrySet().iterator();
        while (usedSlabBytes + chunkBytes > maxMemoryBytes && it.hasNext()) {
            Entry victim = it.next().getValue();
            usedSlabBytes -= victim.slabBytes;
            it.remove();
            evictions++;
        }

        Entry e = new Entry(key);
        e.flags = flags;
        e.data = data;
        e.slabClass = slabCls;
        e.slabBytes = chunkBytes;
        e.expireAtSec = expireAtSec;
        e.casUnique = nextCas++;

        lru.put(key, e);
        usedSlabBytes += chunkBytes;
    }

    private Entry getLiveEntry(String key, boolean touchLruOrder) {
        Entry e = touchLruOrder ? lru.get(key) : getWithoutAccessOrder(key);
        if (e == null) {
            return null;
        }
        if (e.expireAtSec > 0 && clockSec.getAsLong() >= e.expireAtSec) {
            removeEntry(key);
            return null;
        }
        return e;
    }

    private Entry getWithoutAccessOrder(String key) {
        for (var kv : lru.entrySet()) {
            if (kv.getKey().equals(key)) {
                return kv.getValue();
            }
        }
        return null;
    }

    private void removeEntry(String key) {
        Entry old = lru.remove(key);
        if (old != null) {
            usedSlabBytes -= old.slabBytes;
        }
    }

    public synchronized void purgeExpired() {
        long now = clockSec.getAsLong();
        var it = lru.entrySet().iterator();
        while (it.hasNext()) {
            Entry e = it.next().getValue();
            if (e.expireAtSec > 0 && now >= e.expireAtSec) {
                usedSlabBytes -= e.slabBytes;
                it.remove();
            }
        }
    }

    public synchronized List<ItemView> snapshotItemsLruOrder() {
        purgeExpired();
        long now = clockSec.getAsLong();
        List<ItemView> out = new ArrayList<>(lru.size());
        // LinkedHashMap iterates from Least-Recently-Used -> Most-Recently-Used
        for (Entry e : lru.values()) {
            long ttl = e.expireAtSec == 0 ? -1L : Math.max(0L, e.expireAtSec - now);
            String pv = new String(e.data, 0, Math.min(e.data.length, 32), StandardCharsets.UTF_8);
            out.add(new ItemView(e.key, e.flags, e.data.length, e.slabClass, e.slabBytes, e.casUnique, ttl, pv));
        }
        return out;
    }

    public synchronized long evictionsCount() {
        return evictions;
    }

    public synchronized long usedSlabBytes() {
        return usedSlabBytes;
    }

    private long normalizeExpiry(long exptime) {
        if (exptime == 0) {
            return 0L;
        }
        // Per Memcached protocol: values <= 30 days (2592000s) are relative offsets; > 30 days are Unix timestamps
        if (exptime <= 2_592_000L) {
            return clockSec.getAsLong() + exptime;
        }
        return exptime;
    }

    private static boolean isValidKey(String key) {
        if (key == null || key.isEmpty() || key.getBytes(StandardCharsets.UTF_8).length > MAX_KEY_BYTES) {
            return false;
        }
        for (int i = 0; i < key.length(); i++) {
            char c = key.charAt(i);
            if (c <= 0x20 || c == 0x7F) {
                return false;
            }
        }
        return true;
    }

    private static void replyIfNeeded(ByteArrayOutputStream out, boolean noreply, String text) {
        if (!noreply) {
            writeAscii(out, text);
        }
    }

    private static void writeAscii(ByteArrayOutputStream out, String s) {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        out.write(b, 0, b.length);
    }

    private static String readCrlfLine(InputStream in) throws IOException {
        ByteArrayOutputStream bos = new ByteArrayOutputStream(64);
        while (true) {
            int b = in.read();
            if (b == -1) {
                return bos.size() == 0 ? null : bos.toString(StandardCharsets.UTF_8);
            }
            if (b == '\n') {
                byte[] raw = bos.toByteArray();
                int len = (raw.length > 0 && raw[raw.length - 1] == '\r') ? raw.length - 1 : raw.length;
                return new String(raw, 0, len, StandardCharsets.UTF_8);
            }
            bos.write(b);
        }
    }

    private static int compareUnsigned(long x, long y) {
        return Long.compare(x ^ Long.MIN_VALUE, y ^ Long.MIN_VALUE);
    }

    private static long parseUnsignedLong(String s) {
        if (s == null || s.isEmpty()) {
            throw new NumberFormatException("empty string");
        }
        int start = 0;
        if (s.charAt(0) == '+') {
            start = 1;
            if (start == s.length()) {
                throw new NumberFormatException(s);
            }
        }
        long val = 0L;
        for (int i = start; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                throw new NumberFormatException(s);
            }
            int digit = c - '0';
            if (compareUnsigned(val, 1844674407370955161L) > 0
                    || (val == 1844674407370955161L && digit > 5)) {
                throw new NumberFormatException("overflow: " + s);
            }
            val = val * 10L + digit;
        }
        return val;
    }

    private static String toUnsignedString(long x) {
        if (x >= 0L) {
            return Long.toString(x);
        }
        long quotient = (x >>> 1) / 5L;
        long rem = x - quotient * 10L;
        return Long.toString(quotient) + Long.toString(rem);
    }
}
