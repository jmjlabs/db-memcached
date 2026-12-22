(function () {
  const badge = document.getElementById("wasmStatus");
  const term = document.getElementById("terminalOut");
  const memBadge = document.getElementById("memBadge");
  const lruBody = document.getElementById("lruBody");
  const maxEl = document.getElementById("maxBytes");
  const advEl = document.getElementById("advSec");
  const wireEl = document.getElementById("wireInput");

  const presets = {
    cas: {
      max: "512",
      wire: "set profile:jinto 0 45 9\narchitect\ngets profile:jinto\ncas profile:jinto 0 45 6 1\nsenior\ncas profile:jinto 0 45 5 1\nstale"
    },
    evict: {
      max: "256",
      wire: "set k1 0 0 5\nalpha\nset k2 0 0 4\nbeta\nset k3 0 0 5\ngamma\nset k4 0 0 5\ndelta\nget k1\nset k5 0 0 7\nepsilon\nstats"
    },
    counters: {
      max: "512",
      wire: "set quota:req 0 0 2\n10\nincr quota:req 25\ndecr quota:req 8\nset tag 0 0 3\n-v2\nprepend tag 0 0 3\napi\nget quota:req tag"
    },
    stats: {
      max: "512",
      wire: "stats\nstats slabs\nversion"
    }
  };

  document.querySelectorAll("[data-preset]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const p = presets[btn.dataset.preset];
      if (!p) return;
      maxEl.value = p.max;
      wireEl.value = p.wire;
      runBatch(btn.dataset.preset !== "stats");
    });
  });

  document.getElementById("sendBtn").addEventListener("click", () => runBatch(false));
  document.getElementById("resetBtn").addEventListener("click", () => runBatch(true));

  function runBatch(resetCache) {
    if (typeof window.jmjDemoDispatch !== "function") return;
    const res = JSON.parse(window.jmjDemoDispatch(JSON.stringify({
      wire: wireEl.value,
      max_bytes: maxEl.value,
      advance_sec: advEl.value,
      reset: resetCache ? "true" : "false"
    })));
    advEl.value = "0";

    if (!res.ok) {
      term.textContent = "MemcachedException:\n  " + res.error;
      return;
    }

    memBadge.textContent = res.used_bytes + " / " + res.max_bytes + " B";
    term.textContent = res.reply;
    document.getElementById("mItems").textContent = res.item_count;
    document.getElementById("mUsed").textContent = res.used_bytes + " B";
    document.getElementById("mEvict").textContent = res.evictions;

    lruBody.innerHTML = "";
    (res.items || []).forEach((it) => {
      const tr = document.createElement("tr");
      tr.innerHTML =
        "<td>" + it.key + "</td>" +
        "<td>#" + it.slab + " (" + it.chunk + "B)</td>" +
        "<td>" + it.cas + "</td>" +
        "<td>" + (it.ttl < 0 ? "∞" : (it.ttl + "s")) + "</td>" +
        "<td>" + it.preview + "</td>";
      lruBody.appendChild(tr);
    });
  }

  try {
    if (typeof main === "function") {
      main([]);
    }
    badge.textContent = "TeaVM Java AOT Active";
    badge.classList.add("ready");
    runBatch(true);
  } catch (err) {
    badge.textContent = "TeaVM Boot Error";
    term.textContent = "Failed to initialize teavm.js: " + err.message;
  }
})();
