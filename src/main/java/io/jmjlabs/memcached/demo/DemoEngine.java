package io.jmjlabs.memcached.demo;

import io.jmjlabs.memcached.MemcachedEngine;
import io.jmjlabs.memcached.MemcachedException;
import java.nio.charset.StandardCharsets;
import java.util.List;

public final class DemoEngine {
    private long virtualSec = 1_766_400_000L;
    private long maxBytes = 512L;
    private MemcachedEngine engine = new MemcachedEngine(maxBytes, () -> virtualSec);

    public String dispatchJson(String requestJson) {
        String wireText = extractJsonString(requestJson, "wire", "version\r\n");
        String maxBytesStr = extractJsonString(requestJson, "max_bytes", "512");
        String advSecStr = extractJsonString(requestJson, "advance_sec", "0");
        boolean reset = "true".equalsIgnoreCase(extractJsonString(requestJson, "reset", "false"));

        long reqMax = 512L;
        try {
            reqMax = Long.parseLong(maxBytesStr.trim());
        } catch (RuntimeException ignored) {
            // keep 512
        }

        if (reset || reqMax != maxBytes) {
            maxBytes = Math.max(128L, reqMax);
            virtualSec = 1_766_400_000L;
            engine = new MemcachedEngine(maxBytes, () -> virtualSec);
        }

        try {
            long adv = Long.parseLong(advSecStr.trim());
            if (adv > 0) {
                virtualSec += adv;
            }
        } catch (RuntimeException ignored) {
            // no jump
        }

        try {
            String crlfNormalized = normalizeWireCrlf(wireText);
            byte[] reply = engine.processWireBatch(crlfNormalized.getBytes(StandardCharsets.UTF_8));
            String replyText = new String(reply, StandardCharsets.UTF_8);

            List<MemcachedEngine.ItemView> items = engine.snapshotItemsLruOrder();
            StringBuilder itemsJson = new StringBuilder("[");
            for (int i = 0; i < items.size(); i++) {
                if (i > 0) {
                    itemsJson.append(',');
                }
                MemcachedEngine.ItemView it = items.get(i);
                itemsJson.append("{\"key\":");
                appendJsonString(it.key(), itemsJson);
                itemsJson.append(",\"slab\":").append(it.slabClass());
                itemsJson.append(",\"chunk\":").append(it.slabChunkBytes());
                itemsJson.append(",\"cas\":").append(it.casToken());
                itemsJson.append(",\"ttl\":").append(it.ttlSec());
                itemsJson.append(",\"preview\":");
                appendJsonString(it.preview(), itemsJson);
                itemsJson.append('}');
            }
            itemsJson.append(']');

            StringBuilder resp = new StringBuilder();
            resp.append("{\"ok\":true");
            resp.append(",\"used_bytes\":").append(engine.usedSlabBytes());
            resp.append(",\"max_bytes\":").append(maxBytes);
            resp.append(",\"evictions\":").append(engine.evictionsCount());
            resp.append(",\"item_count\":").append(items.size());
            resp.append(",\"reply\":");
            appendJsonString(replyText, resp);
            resp.append(",\"items\":").append(itemsJson);
            resp.append("}");
            return resp.toString();
        } catch (MemcachedException ex) {
            StringBuilder resp = new StringBuilder();
            resp.append("{\"ok\":false,\"error\":");
            appendJsonString(ex.getMessage(), resp);
            resp.append("}");
            return resp.toString();
        }
    }

    public static String runCliDemo() {
        MemcachedEngine eng = new MemcachedEngine(256L);
        String wire = "set user:1 0 300 5\r\njinto\r\n"
                + "gets user:1\r\n"
                + "cas user:1 0 300 9 1\r\narchitect\r\n"
                + "cas user:1 0 300 5 1\r\nstale\r\n"
                + "set k2 0 0 16\r\n0123456789abcdef\r\n"
                + "set k3 0 0 16\r\n0123456789abcdef\r\n"
                + "set k4 0 0 16\r\n0123456789abcdef\r\n"
                + "stats\r\n";

        byte[] res = eng.processWireBatch(wire.getBytes(StandardCharsets.UTF_8));
        return "=== db-memcached ASCII Protocol, CAS Optimistic Concurrency & Slab/LRU Eviction ===\n\n"
                + new String(res, StandardCharsets.UTF_8);
    }

    private static String normalizeWireCrlf(String raw) {
        String lf = raw.replace("\r\n", "\n");
        if (!lf.endsWith("\n")) {
            lf = lf + "\n";
        }
        return lf.replace("\n", "\r\n");
    }

    private static String extractJsonString(String json, String key, String fallback) {
        if (json == null) {
            return fallback;
        }
        String needle = "\"" + key + "\"";
        int kPos = json.indexOf(needle);
        if (kPos < 0) {
            return fallback;
        }
        int colon = json.indexOf(':', kPos + needle.length());
        if (colon < 0) {
            return fallback;
        }
        int i = colon + 1;
        while (i < json.length() && Character.isWhitespace(json.charAt(i))) {
            i++;
        }
        if (i >= json.length() || json.charAt(i) != '"') {
            return fallback;
        }
        i++;
        StringBuilder sb = new StringBuilder();
        while (i < json.length()) {
            char c = json.charAt(i++);
            if (c == '"') {
                return sb.toString();
            }
            if (c == '\\' && i < json.length()) {
                char esc = json.charAt(i++);
                switch (esc) {
                    case 'n' -> sb.append('\n');
                    case 'r' -> sb.append('\r');
                    case 't' -> sb.append('\t');
                    case '"' -> sb.append('"');
                    case '\\' -> sb.append('\\');
                    default -> sb.append(esc);
                }
            } else {
                sb.append(c);
            }
        }
        return fallback;
    }

    private static void appendJsonString(String s, StringBuilder sb) {
        sb.append('"');
        if (s != null) {
            for (int i = 0; i < s.length(); i++) {
                char c = s.charAt(i);
                switch (c) {
                    case '"' -> sb.append("\\\"");
                    case '\\' -> sb.append("\\\\");
                    case '\n' -> sb.append("\\n");
                    case '\r' -> sb.append("\\r");
                    case '\t' -> sb.append("\\t");
                    default -> sb.append(c);
                }
            }
        }
        sb.append('"');
    }
}
