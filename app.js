const $ = id => document.getElementById(id);
const fmt = x => x == null || !Number.isFinite(Number(x))
  ? "--"
  : Number(x).toFixed(2);

// Add your deployed backend URL here later.
const API_BASE = String(window.KOG_API_BASE || "").replace(/\/+$/, "");

let socket;
let reconnectTimer;

function render(s) {
  $("status").textContent = s.status || "UNKNOWN";
  $("engine").textContent = s.status || "UNKNOWN";
  $("price").textContent = fmt(s.last);
  $("bid").textContent = fmt(s.bid);
  $("ask").textContent = fmt(s.ask);
  $("spread").textContent = fmt(s.spread);
  $("age").textContent = s.quote_age == null
    ? "--"
    : Number(s.quote_age).toFixed(1) + "s";

  $("bias").textContent = s.bias || "UNKNOWN";
  $("error").textContent = s.last_error || "No errors reported.";
  $("updated").textContent = s.updated
    ? "Updated " + new Date(s.updated).toLocaleString()
    : "";

  const p = s.setup;

  $("setupStatus").textContent = p?.status || "SCANNING";
  $("setupText").textContent = p
    ? `${p.direction} candidate · waiting for exact price ${fmt(p.entry)}. Confirm the setup remains valid before acting.`
    : "No valid setup. Scanning for the next qualifying structure.";

  $("direction").textContent = p?.direction || "--";
  $("entry").textContent = fmt(p?.entry);
  $("sl").textContent = fmt(p?.sl);
  $("tp1").textContent = fmt(p?.tp1);
  $("tp2").textContent = fmt(p?.tp2);
  $("rr").textContent = p
    ? `1:${p.rr1} / 1:${p.rr2}`
    : "--";

  const sig = s.signal;

  $("signalStatus").textContent = sig ? "TRIGGERED" : "NONE";
  $("signalText").textContent = sig
    ? `${sig.direction} · Entry ${fmt(sig.entry)} · SL ${fmt(sig.sl)} · TP1 ${fmt(sig.tp1)} · TP2 ${fmt(sig.tp2)} · triggered ${sig.triggered ? new Date(sig.triggered).toLocaleString() : "time unavailable"}`
    : "No confirmed entry yet. The engine will keep scanning.";
}

function showBackendMissing() {
  $("status").textContent = "BACKEND NOT CONFIGURED";
  $("engine").textContent = "NOT CONNECTED";
  $("error").textContent =
    "The website is online, but the Python backend URL has not been configured yet.";
}

async function connect() {
  if (!API_BASE) {
    showBackendMissing();
    return;
  }

  try {
    const response = await fetch(`${API_BASE}/api/state`, {
      cache: "no-store"
    });

    if (!response.ok) {
      throw new Error(`Backend returned HTTP ${response.status}`);
    }

    render(await response.json());

  } catch (error) {
    $("status").textContent = "BACKEND OFFLINE";
    $("engine").textContent = "NOT CONNECTED";
    $("error").textContent = error.message;
  }

  const wsBase = API_BASE
    .replace(/^http:/i, "ws:")
    .replace(/^https:/i, "wss:");

  try {
    socket = new WebSocket(`${wsBase}/ws`);

    socket.onmessage = event => {
      try {
        const message = JSON.parse(event.data);
        if (message.type === "state") {
          render(message.data);
        }
      } catch {
        $("error").textContent =
          "Received an unreadable message from the backend.";
      }
    };

    socket.onerror = () => {
      $("status").textContent = "LIVE FEED CONNECTION ERROR";
    };

    socket.onclose = () => {
      $("status").textContent = "RECONNECTING";
      clearTimeout(reconnectTimer);
      reconnectTimer = setTimeout(connect, 5000);
    };

  } catch (error) {
    $("error").textContent = error.message;
  }
}

if ("serviceWorker" in navigator) {
  navigator.serviceWorker.register("./sw.js").catch(() => {});
}

connect();
