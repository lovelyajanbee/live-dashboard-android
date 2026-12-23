// Local Android WebView fetch bridge: routes /api/* calls directly to in-app Kotlin Upstox/SQLite engine (zero hosting).
(function () {
  if (!window.AndroidBridge || typeof window.AndroidBridge.callApi !== "function") return;
  const origFetch = window.fetch.bind(window);
  const pending = new Map();
  let seq = 1;

  window.__androidResolve = function (reqId, status, bodyText) {
    const entry = pending.get(reqId);
    if (!entry) return;
    pending.delete(reqId);
    const headers = new Headers({ "Content-Type": "application/json" });
    entry.resolve(new Response(bodyText ?? "{}", { status: Number(status) || 200, headers }));
  };

  window.__androidReject = function (reqId, msg) {
    const entry = pending.get(reqId);
    if (!entry) return;
    pending.delete(reqId);
    entry.reject(new Error(msg || "Android bridge call failed"));
  };

  window.fetch = function (input, init) {
    const urlStr = typeof input === "string" ? input : (input && input.url) || "";
    let rel = urlStr;
    try {
      if (urlStr.startsWith("http://") || urlStr.startsWith("https://")) {
        const u = new URL(urlStr);
        if (u.origin === window.location.origin) {
          rel = u.pathname + u.search;
        }
      }
    } catch (_) {}

    if (!rel.startsWith("/api/")) {
      return origFetch(input, init);
    }

    const method = ((init && init.method) || "GET").toUpperCase();
    let body = "";
    if (init && init.body != null) {
      body = typeof init.body === "string" ? init.body : JSON.stringify(init.body);
    }
    const id = seq++;
    return new Promise((resolve, reject) => {
      pending.set(id, { resolve, reject });
      try {
        window.AndroidBridge.callApi(id, method, rel, body);
      } catch (err) {
        pending.delete(id);
        reject(err);
      }
    });
  };
})();
