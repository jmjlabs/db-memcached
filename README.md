# db-memcached

Zero-dependency Memcached ASCII wire-protocol cache server in Java 25 LTS implementing `set`/`add`/`replace`/`append`/`prepend`, `gets` + `cas` 64-bit optimistic concurrency control, power-of-1.25 slab-class accounting, byte-bounded LRU eviction, Virtual-Thread TCP `:11211` concurrency, and a TeaVM AOT browser playground.

## System Intention & Functional Specification

`db-memcached` provides a high-throughput volatile key-value caching daemon speaking the standard Memcached ASCII wire protocol on port `11211`:

- **Full Storage, Retrieval & Mutation Commands:** Supports `set`, `add`, `replace`, `append`, `prepend`, and `cas` (with `uint32` client flags, relative `<= 30d` or Unix-epoch `exptime`, exact `<bytes>\r\n` binary-safe data blocks, and `noreply` quiet mode), multi-key `get` / `gets`, `delete`, unsigned 64-bit `incr` / `decr` (clamping underflow at `0`), `touch`, `flush_all`, `version`, `stats`, and `stats slabs`.
- **Optimistic Concurrency via Monotonic `CAS` Tokens:** Assigns a strictly increasing 64-bit `casUnique` token on every mutation; `cas` updates succeed (`STORED`) only when the caller's token matches the live entry, returning `EXISTS` on concurrent write conflicts or `NOT_FOUND` if evicted/expired.
- **Power-of-1.25 Slab-Class Sizing & Byte-Bounded LRU:** Maps items into 8-byte-aligned slab chunk classes (`64 B`..`1 MiB`) and evicts least-recently-accessed entries (`accessOrder = true`) whenever new allocations exceed `-m` (`maxMemoryBytes`).

## Architecture & Data Flow

```text
  Memcached Clients (TCP :11211 Pipelined ASCII/Binary Data)
                            |
                            v
 +----------------------------------------------------------+
 |                       db-memcached                       |
 |                                                          |
 |  +----------------------+    +------------------------+  |
 |  | MemcachedTcpServer   |--->| Wire Command Parser    |  |
 |  | (Java 25 Virtual     |    | - Header + N-Byte Block|  |
 |  |  Thread Per Client)  |    | - noreply Quiet Flag   |  |
 |  +----------------------+    +-----------+------------+  |
 |                                          |               |
 |                                          v               |
 |                              +------------------------+  |
 |                              | MemcachedEngine        |  |
 |                              | - 1.25x Slab Classes   |  |
 |                              | - Access-Ordered LRU   |  |
 |                              | - 64-Bit CAS Tokens    |  |
 |                              +------------------------+  |
 +----------------------------------------------------------+
```

## Module Responsibilities

| Module / File | Responsibility |
| :--- | :--- |
| `MemcachedException.java` | Oversized slab or configuration error exception. |
| `MemcachedEngine.java` | Memcached ASCII wire parser, `CAS` validator, 1.25x slab-class sizing table, byte-budget LRU map, TTL expiration, and `stats` / `stats slabs` exporter. |
| `net/MemcachedTcpServer.java` | Java 25 Virtual-Thread TCP listener with pipelined `BufferedInputStream` / `BufferedOutputStream` batch flushing. |
| `demo/DemoEngine.java` | Pure-Java virtual-clock cache and LRU/slab visualizer shared by `--demo` and TeaVM. |
| `src/teavm/java/.../WebBridge.java` | TeaVM `@JSFunctor` bridge exporting `window.jmjDemoDispatch`. |
| `cli/Main.java` | CLI daemon entrypoint supporting `-p`/`--port`, `-m`/`--memory-mb`, and `--demo`. |

## Design Decisions & Trade-offs

- **Non-Promoting Lookups on `add` / `delete` / `cas` Misses:** Calling `LinkedHashMap.get(key)` when `accessOrder == true` promotes the entry to MRU. For existence checks during `add` or `delete`, `getWithoutAccessOrder` inspects the entry without promoting a doomed or rejected key ahead of genuinely read hot items.
- **30-Day Relative vs. Absolute `exptime` Threshold:** Following the Memcached protocol specification, expiration values `1..2,592,000` (`60 * 60 * 24 * 30`) are interpreted as seconds relative to `clockSec`, while larger values are treated directly as Unix epoch timestamps.

## Time & Space Complexity

*Note: Complexity assumes $K$ cached keys, multi-get batch size $G$, and `S` precomputed slab classes ($\approx 42$ classes up to `1 MiB`).*

| Operation | Time Complexity | Space Complexity |
| :--- | :--- | :--- |
| `set` / `add` / `replace` / `cas` | $O(1)$ amortized (+ $O(E)$ evicted victims) | $O(B)$ payload bytes |
| Multi-Key `get` / `gets` ($G$ keys) | $O(G)$ | $O(1)$ streaming write |
| Slab Class Selection | $O(S)$ (`<= 42` fixed classes) | $O(1)$ |

## Edge Cases Handled

- **Binary Payloads Containing `\r\n`:** Reads storage data blocks strictly by declared byte length (`in.readNBytes(byteLen)`) followed by explicit `\r\n` verification so arbitrary serialized bytes containing newlines do not split commands prematurely.
- **Unsigned `decr` Floor at `0`:** Clamps decrements larger than the current counter value at `0` per Memcached specification rather than wrapping negative.
- **Key Hygiene & Size Caps:** Rejects keys containing whitespace/control characters or exceeding `250` UTF-8 bytes (`CLIENT_ERROR`), as well as values exceeding `1 MiB`.

## Usage & Verification Commands

```bash
# Compile with strict warnings, run JUnit 5 suite, and package executable JAR
make lint
make test
make build

# Run self-contained CLI CAS conflict & slab-eviction walkthrough
make demo

# Build static GitHub Pages TeaVM playground (./dist)
make build-pages

# Launch Memcached TCP server on port 11211 with a 128 MiB slab cap
java -jar target/db-memcached.jar -p 11211 -m 128
```

## Key Engineering Learnings

- **`CAS` Version Bump on Every Mutation Path:** Not only `set` and `cas`, but also `append`, `prepend`, `incr`, and `decr` must allocate a fresh `nextCas++` token so concurrent `gets` -> `cas` readers detect intermediate counter or suffix modifications reliably.
- **Negative `exptime` Immediate Invalidation:** In Memcached clients, passing a negative `exptime` to `set` or `touch` is a standard idiom to force immediate cache invalidation while still replying `STORED` or `TOUCHED`.
