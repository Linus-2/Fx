
import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

import httpx
import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

# =====================================================
# KING OF GOLD — XAU/USD SNIPER ENGINE
# =====================================================

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("king_of_gold")

API_KEY = os.getenv("sft_vrEyngZNWASHSioRz8Lx0Cr_b4bCRrHjSo15amxb5_w", "").strip()
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()

API_BASE = "https://api.sifting.io"
WS_URL = "wss://stream.sifting.io/ws/v1"

SYMBOL = "XAUUSD"
PRODUCT = "com"

POLL_SECONDS = 30
MAX_AGE = 30
MAX_SPREAD = 1.00
ALERT_COOLDOWN = 900

BASE_EQUITY = 50.0
RISK_PERCENT = 0.01
TP1_R = 1.5
TP2_R = 2.5

ALLOWED_ORIGINS = [
    x.strip()
    for x in os.getenv(
        "ALLOWED_ORIGINS",
        "https://linus-2.github.io"
    ).split(",")
    if x.strip()
]

state: dict[str, Any] = {
    "status": "STARTING",
    "symbol": "XAU/USD",
    "bid": None,
    "ask": None,
    "last": None,
    "spread": None,
    "quote_time": None,
    "quote_age": None,
    "updated": None,
    "ws_connected": False,
    "last_error": None,
    "bias": "UNKNOWN",
    "setup": None,
    "signal": None,
    "candles": {},
    "risk_usd": round(BASE_EQUITY * RISK_PERCENT, 2),
}

candles: dict[str, list[dict[str, float]]] = {
    "1h": [],
    "15m": [],
    "5m": [],
}

active_setup: dict[str, Any] | None = None
last_signal_id: str | None = None
last_alert_time = 0.0
clients: set[WebSocket] = set()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def number(value: Any) -> float | None:
    try:
        result = float(value)
        if result != result or abs(result) == float("inf"):
            return None
        return result
    except (TypeError, ValueError):
        return None


# =====================================================
# CANDLE DATA
# =====================================================

def extract_rows(data: Any) -> list:
    if isinstance(data, list):
        return data

    if isinstance(data, dict):
        for key in ("candles", "bars", "data", "results", "items"):
            value = data.get(key)
            if isinstance(value, list):
                return value

    raise ValueError("Unrecognized candle response format")


def normalize_candle(row: Any) -> dict[str, float] | None:
    if isinstance(row, dict):
        o = number(row.get("open", row.get("o")))
        h = number(row.get("high", row.get("h")))
        l = number(row.get("low", row.get("l")))
        c = number(row.get("close", row.get("c")))

        timestamp = number(
            row.get("timestamp", row.get("time", row.get("t", 0)))
        )

    elif isinstance(row, (list, tuple)) and len(row) >= 5:
        timestamp = number(row[0])
        o = number(row[1])
        h = number(row[2])
        l = number(row[3])
        c = number(row[4])

    else:
        return None

    if None in (o, h, l, c):
        return None

    return {
        "time": timestamp or 0,
        "open": o,
        "high": h,
        "low": l,
        "close": c,
    }


async def fetch_bars(interval: str) -> list[dict[str, float]]:
    if not API_KEY:
        raise RuntimeError("SIFTING_API_KEY is not configured")

    url = (
        f"{API_BASE}/v1/hist/commodities/"
        f"{SYMBOL}/bars"
    )

    headers = {"X-API-Key": API_KEY}
    params = {"interval": interval, "limit": 200}

    async with httpx.AsyncClient(timeout=15) as client:
        response = await client.get(
            url,
            headers=headers,
            params=params,
        )
        response.raise_for_status()
        payload = response.json()

    rows = extract_rows(payload)
    result = []

    for row in rows:
        candle = normalize_candle(row)
        if candle:
            result.append(candle)

    if len(result) < 55:
        raise ValueError(
            f"Not enough {interval} candles: received {len(result)}"
        )

    candles[interval] = result
    state["candles"][interval] = result[-60:]

    return result


# =====================================================
# MARKET STRUCTURE
# =====================================================

def ema(values: list[float], period: int) -> float:
    multiplier = 2 / (period + 1)
    result = values[0]

    for value in values[1:]:
        result = (value * multiplier) + (
            result * (1 - multiplier)
        )

    return result


def determine_h1_bias(
    data: list[dict[str, float]]
) -> str:
    closes = [x["close"] for x in data]

    fast = ema(closes[-60:], 20)
    slow = ema(closes[-60:], 50)
    latest = closes[-1]

    if fast > slow and latest > fast:
        return "BULLISH"

    if fast < slow and latest < fast:
        return "BEARISH"

    return "NEUTRAL"


def detect_m15_sweep(
    data: list[dict[str, float]]
) -> dict[str, Any] | None:
    if len(data) < 15:
        return None

    previous = data[-13:-1]
    current = data[-1]

    previous_low = min(x["low"] for x in previous)
    previous_high = max(x["high"] for x in previous)

    # Bullish liquidity sweep
    if (
        current["low"] < previous_low
        and current["close"] > previous_low
    ):
        return {
            "direction": "BUY",
            "extreme": current["low"],
        }

    # Bearish liquidity sweep
    if (
        current["high"] > previous_high
        and current["close"] < previous_high
    ):
        return {
            "direction": "SELL",
            "extreme": current["high"],
        }

    return None


def detect_m5_fvg(
    data: list[dict[str, float]],
    direction: str,
) -> tuple[float, float] | None:
    if len(data) < 3:
        return None

    first = data[-3]
    latest = data[-1]

    if direction == "BUY":
        if latest["low"] > first["high"]:
            return first["high"], latest["low"]

    if direction == "SELL":
        if latest["high"] < first["low"]:
            return latest["high"], first["low"]

    return None


# =====================================================
# SNIPER SETUP BUILDER
# =====================================================

def build_setup() -> None:
    global active_setup

    h1 = candles["1h"]
    m15 = candles["15m"]
    m5 = candles["5m"]

    if not h1 or not m15 or not m5:
        return

    bias = determine_h1_bias(h1)
    state["bias"] = bias

    if bias not in ("BULLISH", "BEARISH"):
        return

    sweep = detect_m15_sweep(m15)

    if not sweep:
        return

    direction = sweep["direction"]

    if direction == "BUY" and bias != "BULLISH":
        return

    if direction == "SELL" and bias != "BEARISH":
        return

    gap = detect_m5_fvg(m5, direction)

    if not gap:
        return

    gap_low, gap_high = gap
    entry = (gap_low + gap_high) / 2

    if direction == "BUY":
        stop_loss = sweep["extreme"] - 0.10
        risk_distance = entry - stop_loss
    else:
        stop_loss = sweep["extreme"] + 0.10
        risk_distance = stop_loss - entry

    if risk_distance <= 0:
        return

    if risk_distance < 0.30 or risk_distance > 30:
        return

    if direction == "BUY":
        tp1 = entry + risk_distance * TP1_R
        tp2 = entry + risk_distance * TP2_R
    else:
        tp1 = entry - risk_distance * TP1_R
        tp2 = entry - risk_distance * TP2_R

    setup = {
        "symbol": "XAU/USD",
        "direction": direction,
        "entry": round(entry, 2),
        "sl": round(stop_loss, 2),
        "tp1": round(tp1, 2),
        "tp2": round(tp2, 2),
        "rr1": TP1_R,
        "rr2": TP2_R,
        "risk_usd": round(BASE_EQUITY * RISK_PERCENT, 2),
        "created": utc_now(),
        "status": "WAITING FOR ENTRY",
        "gap": [
            round(gap_low, 2),
            round(gap_high, 2),
        ],
        "h1_bias": bias,
        "setup_type": "H1 + M15 SWEEP + M5 FVG",
    }

    # Do not replace an existing valid waiting setup.
    if active_setup:
        return

    active_setup = setup
    state["setup"] = setup
    state["status"] = "WAITING FOR ENTRY"

    logger.info(
        "New %s setup: entry=%s SL=%s TP1=%s TP2=%s",
        direction,
        setup["entry"],
        setup["sl"],
        setup["tp1"],
        setup["tp2"],
    )


# =====================================================
# WEBSOCKET CLIENT BROADCAST
# =====================================================

async def broadcast() -> None:
    if not clients:
        return

    message = json.dumps({
        "type": "state",
        "data": state,
    })

    disconnected = []

    for client in list(clients):
        try:
            await client.send_text(message)
        except Exception:
            disconnected.append(client)

    for client in disconnected:
        clients.discard(client)


# =====================================================
# TELEGRAM ALERTS
# =====================================================

async def notify(message: str) -> None:
    global last_alert_time

    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return

    now = time.time()

    if now - last_alert_time < ALERT_COOLDOWN:
        return

    url = (
        f"https://api.telegram.org/"
        f"bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    )

    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": message,
    }

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.post(url, json=payload)
            response.raise_for_status()

        last_alert_time = now

    except httpx.HTTPError as exc:
        logger.warning("Telegram alert failed: %s", exc)


# =====================================================
# ENTRY MONITOR
# =====================================================

async def evaluate_tick() -> None:
    global active_setup, last_signal_id

    if not active_setup:
        return

    bid = number(state["bid"])
    ask = number(state["ask"])

    if bid is None or ask is None:
        return

    age = number(state["quote_age"])
    spread = number(state["spread"])

    if (
        age is None
        or age > MAX_AGE
        or spread is None
        or spread > MAX_SPREAD
    ):
        active_setup["status"] = "WAITING — FEED/SPREAD FILTER"
        state["status"] = "WAITING"
        return

    direction = active_setup["direction"]

    # Invalidate if price reaches the stop before entry.
    if direction == "BUY" and bid <= active_setup["sl"]:
        active_setup = None
        state["setup"] = None
        state["status"] = "SCANNING"
        logger.info("BUY setup invalidated")
        return

    if direction == "SELL" and ask >= active_setup["sl"]:
        active_setup = None
        state["setup"] = None
        state["status"] = "SCANNING"
        logger.info("SELL setup invalidated")
        return

    entry_price = ask if direction == "BUY" else bid

    reached = (
        entry_price <= active_setup["entry"]
        if direction == "BUY"
        else entry_price >= active_setup["entry"]
    )

    if not reached:
        active_setup["status"] = "WAITING FOR ENTRY"
        state["status"] = "WAITING FOR ENTRY"
        return

    signal_id = (
        f"{direction}-{active_setup['created']}"
    )

    if signal_id == last_signal_id:
        return

    last_signal_id = signal_id

    signal = {
        **active_setup,
        "status": "ENTRY_TRIGGERED",
        "trigger_price": round(entry_price, 2),
        "triggered": utc_now(),
        "signal_id": signal_id,
    }

    state["signal"] = signal
    state["setup"] = None
    state["status"] = "SIGNAL"

    active_setup = None

    message = (
        f"KING OF GOLD — XAUUSD {direction}\n"
        f"Entry: {signal['entry']}\n"
        f"Trigger: {signal['trigger_price']}\n"
        f"SL: {signal['sl']}\n"
        f"TP1: {signal['tp1']}\n"
        f"TP2: {signal['tp2']}\n"
        "Confirm against your broker quote before execution."
    )

    await notify(message)
    await broadcast()


# =====================================================
# LIVE QUOTE WEBSOCKET
# =====================================================

async def websocket_feed() -> None:
    if not API_KEY:
        state["status"] = "CONFIG REQUIRED"
        state["last_error"] = "SIFTING_API_KEY is missing"
        return

    delay = 2

    while True:
        try:
            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
            ) as ws:

                await ws.send(json.dumps({
                    "op": "auth",
                    "key": API_KEY,
                }))

                raw_ack = await asyncio.wait_for(
                    ws.recv(),
                    timeout=10,
                )

                ack = json.loads(raw_ack)

                if ack.get("f") != "ack":
                    raise RuntimeError(
                        f"WebSocket authentication failed: {ack}"
                    )

                await ws.send(json.dumps({
                    "op": "subscribe",
                    "product": PRODUCT,
                    "symbols": [SYMBOL],
                }))

                state["ws_connected"] = True
                state["status"] = "LIVE"
                state["last_error"] = None

                delay = 2
                await broadcast()

                async for raw in ws:
                    message = json.loads(raw)

                    if (
                        message.get("f") == "tick"
                        and message.get("s") == SYMBOL
                    ):
                        bid = number(message.get("b"))
                        ask = number(message.get("a"))

                        state["bid"] = bid
                        state["ask"] = ask

                        state["last"] = (
                            number(message.get("p"))
                            or (
                                (bid + ask) / 2
                                if bid is not None and ask is not None
                                else None
                            )
                        )

                        state["spread"] = (
                            round(ask - bid, 3)
                            if bid is not None and ask is not None
                            else None
                        )

                        timestamp = number(message.get("t"))
                        state["quote_time"] = timestamp

                        if timestamp:
                            state["quote_age"] = max(
                                0,
                                time.time() - timestamp / 1000,
                            )
                        else:
                            state["quote_age"] = None

                        state["updated"] = utc_now()

                        await evaluate_tick()
                        await broadcast()

                    elif message.get("f") == "error":
                        state["last_error"] = message.get(
                            "message",
                            "Provider WebSocket error",
                        )

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            state["ws_connected"] = False
            state["status"] = "RECONNECTING"
            state["last_error"] = str(exc)

            logger.warning("WebSocket disconnected: %s", exc)
            await broadcast()

            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)


# =====================================================
# CANDLE SCANNER
# =====================================================

async def candle_loop() -> None:
    if not API_KEY:
        return

    while True:
        try:
            await fetch_bars("1h")
            await fetch_bars("15m")
            await fetch_bars("5m")

            # Only build a new setup when there isn't one waiting.
            if not active_setup:
                build_setup()

            if not state["ws_connected"]:
                state["status"] = "SCANNING — WAITING FOR FEED"

            await broadcast()

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            state["last_error"] = str(exc)
            state["status"] = "DATA ERROR"

            logger.exception("Candle scanner failed")
            await broadcast()

        await asyncio.sleep(POLL_SECONDS)


# =====================================================
# REST QUOTE
# =====================================================

async def fetch_rest_quote() -> dict[str, Any]:
    if not API_KEY:
        raise RuntimeError("SIFTING_API_KEY is missing")

    url = f"{API_BASE}/v1/last/quote/{PRODUCT}/{SYMBOL}"

    async with httpx.AsyncClient(timeout=15) as client:
        response = await client.get(
            url,
            headers={"X-API-Key": API_KEY},
        )
        response.raise_for_status()
        return response.json()


# =====================================================
# APPLICATION LIFESPAN
# =====================================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    tasks = [
        asyncio.create_task(websocket_feed()),
        asyncio.create_task(candle_loop()),
    ]

    app.state.tasks = tasks

    yield

    for task in tasks:
        task.cancel()

    await asyncio.gather(*tasks, return_exceptions=True)


app = FastAPI(
    title="KING OF GOLD",
    description="XAU/USD sniper signal monitoring desk",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


# =====================================================
# HTTP ROUTES
# =====================================================

@app.get("/")
async def home():
    return {
        "name": "KING OF GOLD",
        "status": state["status"],
        "message": "XAU/USD signal backend is running",
    }


@app.get("/health")
async def health():
    return {
        "ok": True,
        "status": state["status"],
        "api_key_configured": bool(API_KEY),
        "websocket_connected": state["ws_connected"],
        "last_error": state["last_error"],
    }


@app.get("/api/state")
async def api_state():
    return state


@app.get("/api/candles")
async def api_candles():
    return {
        "symbol": SYMBOL,
        "candles": state["candles"],
    }


@app.get("/quote")
async def quote():
    try:
        return await fetch_rest_quote()
    except Exception as exc:
        return {
            "status": "DATA ERROR",
            "error": str(exc),
        }


@app.get("/signal")
async def signal():
    if state["signal"]:
        return state["signal"]

    if state["setup"]:
        return state["setup"]

    return {
        "symbol": "XAU/USD",
        "status": state["status"],
        "bias": state["bias"],
        "signal": None,
        "reason": "Waiting for a valid sniper setup",
    }


# =====================================================
# DASHBOARD WEBSOCKET
# =====================================================

@app.websocket("/ws")
async def dashboard_websocket(ws: WebSocket):
    await ws.accept()
    clients.add(ws)

    try:
        await ws.send_text(json.dumps({
            "type": "state",
            "data": state,
        }))

        while True:
            await ws.receive_text()

    except WebSocketDisconnect:
        clients.discard(ws)

    except Exception:
        clients.discard(ws)
                  state["updated"] = utc_now()

                        await evaluate_tick()
                        await broadcast()

                    elif msg.get("f") == "error":

                        state["last_error"] = msg.get(
                            "message",
                            "WebSocket error"
                        )

        except Exception as e:

            state["status"] = "RECONNECTING"
            state["last_error"] = str(e)

            await broadcast()

            await asyncio.sleep(delay)

            delay = min(
                delay * 2,
                60
            )


# =====================================================
# CANDLE SCANNER
# =====================================================

async def candle_loop():

    while True:

        try:

            await fetch_bars("1h")
            await fetch_bars("15m")
            await fetch_bars("5m")

            build_setup()

            await broadcast()

        except Exception as e:

            state["last_error"] = str(e)
            state["status"] = "DATA ERROR"

            await broadcast()

        await asyncio.sleep(POLL)


# =====================================================
# STARTUP / SHUTDOWN
# =====================================================

@app.on_event("startup")
async def startup():

    app.state.tasks = [
        asyncio.create_task(websocket_feed()),
        asyncio.create_task(candle_loop())
    ]


@app.on_event("shutdown")
async def shutdown():

    for task in getattr(app.state, "tasks", []):
        task.cancel()


# =====================================================
# HTTP ROUTES
# =====================================================

@app.get("/")
async def home():

    return FileResponse(
        WEB / "index.html"
    )


@app.get("/api/state")
async def api_state():

    return state


@app.get("/health")
async def health():

    return {
        "ok": True,
        "status": state["status"],
        "key_configured": bool(
            KEY
            and KEY != "INSERT_YOUR_NEW_SIFTINGIO_KEY_HERE"
        )
    }


@app.get("/api/candles")
async def api_candles():

    return {
        "symbol": "XAUUSD",
        "candles": candles
    }


# =====================================================
# WEBSOCKET ROUTE
# =====================================================

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):

    await ws.accept()

    clients.add(ws)

    await ws.send_text(
        json.dumps({
            "type": "state",
            "data": state
        })
    )

    try:

        while True:
            await ws.receive_text()

    except WebSocketDisconnect:

        clients.discard(ws)


# =====================================================
# STATIC FRONTEND FILES
# =====================================================

app.mount(
    "/",
    StaticFiles(
        directory=WEB,
        html=True
    ),
    name="web"
)
["setup"] = None
        state["status"] = "SCANNING"
        return

    reached = (
        price <= active_setup["entry"]
        if direction == "BUY"
        else price >= active_setup["entry"]
    )

    if not reached:
        active_setup["status"] = "WAITING FOR ENTRY"
        return

    signal_id = f"{direction}-{active_setup['created']}"

    if signal_id == last_signal_id:
        return

    last_signal_id = signal_id

    signal = {
        **active_setup,
        "status": "ENTRY_TRIGGERED",
        "trigger_price": round(price, 2),
        "triggered": utc_now(),
        "signal_id": signal_id
    }

    state["signal"] = signal

    active_setup = None
    state["setup"] = None
    state["status"] = "SIGNAL"

    await notify(
        f"KING OF GOLD — XAUUSD {direction}\n"
        f"Entry: {signal['entry']}\n"
        f"SL: {signal['sl']}\n"
        f"TP1: {signal['tp1']}\n"
        f"TP2: {signal['tp2']}\n"
        f"Reference quote: {price}\n"
        "Confirm against broker quote before execution."
    )


# =====================================================
# LIVE WEBSOCKET FEED
# =====================================================

async def websocket_feed():
    if not KEY or KEY == "INSERT_YOUR_NEW_SIFTINGIO_KEY_HERE":
        state["status"] = "CONFIG REQUIRED"
        state["last_error"] = "SiftingIO API key is missing"
        await broadcast()
        return

    delay = 2

    while True:
        try:
            async with websockets.connect(
                WS_URL,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5
            ) as ws:

                await ws.send(json.dumps({
                    "op": "auth",
                    "key": KEY
                }))

                ack = json.loads(
                    await asyncio.wait_for(
                        ws.recv(),
                        timeout=8
                    )
                )

                if ack.get("f") != "ack":
                    raise RuntimeError(
                        f"WebSocket authentication failed: {ack}"
                    )

                await ws.send(json.dumps({
                    "op": "subscribe",
                    "product": "com",
                    "symbols": ["XAUUSD"]
                }))

                state["status"] = "LIVE"
                state["last_error"] = None

                delay = 2

                async for raw in ws:
                    msg = json.loads(raw)

                    if (
                        msg.get("f") == "tick"
                        and msg.get("s") == "XAUUSD"
                    ):
                        state["bid"] = msg.get("b")
                        state["ask"] = msg.get("a")

                        bid = state["bid"]
                        ask = state["ask"]

                        state["last"] = (
                            msg.get("p")
                            or (
                                (bid + ask) / 2
                                if bid is not None and ask is not None
                                else None
                            )
                        )

                        state["spread"] = (
                            round(ask - bid, 3)
                            if ask is not None and bid is not None
                            else None
                        )

                        state["quote_time"] = msg.get("t")

                        state["quote_age"] = (
                            max(
                                0,
                                time.time() - msg["t"] / 1000
                            )
                            if msg.get("t")
                            else None
                        )

                        state["updated"] = utc_now()

                        await evaluate_tick()
                        await broadcast()

                    elif msg.get("f") == "error":
                        state["last_error"] = msg.get(
                            "message",
                            "WebSocket error"
                        )

        except Exception as e:
            state["status"] = "RECONNECTING"
            state["last_error"] = str(e)

            await broadcast()

            await asyncio.sleep(delay)

            delay = min(delay * 2, 60)


# =====================================================
# CANDLE SCANNER
# =====================================================

async def candle_loop():
    while True:
        try:
            await fetch_bars("1h")
            await fetch_bars("15m")
            await fetch_bars("5m")

            build_setup()

            await broadcast()

        except Exception as e:
            state["last_error"] = str(e)
            state["status"] = "DATA ERROR"

            await broadcast()

        await asyncio.sleep(POLL)


# =====================================================
# STARTUP / SHUTDOWN
# =====================================================

@app.on_event("startup")
async def startup():
    app.state.tasks = [
        asyncio.create_task(websocket_feed()),
        asyncio.create_task(candle_loop())
    ]


@app.on_event("shutdown")
async def shutdown():
    for task in getattr(app.state, "tasks", []):
        task.cancel()


# =====================================================
# HTTP ROUTES
# =====================================================

@app.get("/")
async def home():
    return FileResponse(WEB / "index.html")


@app.get("/api/state")
async def api_state():
    return state


@app.get("/health")
async def health():
    return {
        "ok": True,
        "status": state["status"],
        "key_configured": bool(
            KEY and KEY != "INSERT_YOUR_NEW_SIFTINGIO_KEY_HERE"
        )
    }


# =====================================================
# WEBSOCKET ROUTE
# =====================================================

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()

    clients.add(ws)

    await ws.send_text(
        json.dumps({
            "type": "state",
            "data": state
        })
    )

    try:
        while True:
            await ws.receive_text()

    except WebSocketDisconnect:
        clients.discard(ws)


# =====================================================
# STATIC FRONTEND FILES
# =====================================================

app.mount(
    "/",
    StaticFiles(directory=WEB, html=True),
    name="web"
)
