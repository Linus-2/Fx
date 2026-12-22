
const $ = id => document.getElementById(id);

const fmt = x => x == null || !Number.isFinite(Number(x))
  ? "--"
  : Number(x).toFixed(2);

// KING OF GOLD — RENDER BACKEND
const API_BASE = "https://fx-kw6t.onrender.com";

let socket = null;
let reconnectTimer = null;
let reconnectDelay = 3000;
let connecting = false;


// =====================================================
// DASHBOARD RENDERING
// =====================================================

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

  // SNIPER SETUP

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

  // LATEST SIGNAL

  const sig = s.signal;

  $("signalStatus").textContent = sig
    ? "TRIGGERED"
    : "NONE";

  $("signalText").textContent = sig
    ? `${sig.direction} · Entry ${fmt(sig.entry)} · SL ${fmt(sig.sl)} · TP1 ${fmt(sig.tp1)} · TP2 ${fmt(sig.tp2)} · triggered ${sig.triggered ? new Date(sig.triggered).toLocaleString() : "time unavailable"}`
    : "No confirmed entry yet. The engine will keep scanning.";
}


// =====================================================
// CONNECTION STATUS
// =====================================================

function showBackendMissing() {
  $("status").textContent = "BACKEND NOT CONFIGURED";
  $("engine").textContent = "NOT CONNECTED";

  $("error").textContent =
    "The Python backend URL has not been configured.";
}


// =====================================================
// REST API CONNECTION
// =====================================================

async function checkBackend() {
  const response = await fetch(`${API_BASE}/api/state`, {
    method: "GET",
    cache: "no-store"
  });

  if (!response.ok) {
    throw new Error(`Backend returned HTTP ${response.status}`);
  }

  const data = await response.json();

  render(data);

  return data;
}


// =====================================================
// WEBSOCKET CONNECTION
// =====================================================

function connectWebSocket() {
  if (socket && (
    socket.readyState === WebSocket.OPEN ||
    socket.readyState === WebSocket.CONNECTING
  )) {
    return;
  }

  const wsBase = API_BASE
    .replace(/^http:/i, "ws:")
    .replace(/^https:/i, "wss:");

  try {
    socket = new WebSocket(`${wsBase}/ws`);

    socket.onopen = () => {
      reconnectDelay = 3000;
    };

    socket.onmessage = event => {
      try {
        const message = JSON.parse(event.data);

        if (message.type === "state") {
          render(message.data);
        }

      } catch (error) {
        $("error").textContent =
          "Received an unreadable message from the backend.";
      }
    };

    socket.onerror = () => {
      $("error").textContent =
        "Live feed connection error. Reconnecting.";
    };

    socket.onclose = () => {
      $("status").textContent = "RECONNECTING";

      socket = null;

      scheduleReconnect();
    };

  } catch (error) {
    $("error").textContent = error.message;

    scheduleReconnect();
  }
}


// =====================================================
// AUTOMATIC RECONNECTION
// =====================================================

function scheduleReconnect() {
  if (reconnectTimer) {
    return;
  }

  reconnectTimer = setTimeout(async () => {
    reconnectTimer = null;

    await connect();

    reconnectDelay = Math.min(
      reconnectDelay * 2,
      30000
    );

  }, reconnectDelay);
}


// =====================================================
// MAIN CONNECTION
// =====================================================

async function connect() {
  if (!API_BASE) {
    showBackendMissing();
    return;
  }

  if (connecting) {
    return;
  }

  connecting = true;

  try {
    await checkBackend();

    connectWebSocket();

  } catch (error) {
    $("status").textContent = "BACKEND OFFLINE";
    $("engine").textContent = "NOT CONNECTED";

    $("error").textContent = error.message;

    scheduleReconnect();

  } finally {
    connecting = false;
  }
}


// =====================================================
// SERVICE WORKER
// =====================================================

if ("serviceWorker" in navigator) {
  navigator.serviceWorker.register("./sw.js")
    .catch(error => {
      console.error("Service worker:", error);
    });
}


// =====================================================
// START KING OF GOLD
// =====================================================

connect();
