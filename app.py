
import os
import asyncio
import json
import time

from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any

import httpx
import websockets

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles


# =====================================================
# KING OF GOLD — CONFIGURATION
# =====================================================

# Insert your rotated SiftingIO key here.
KEY = "sft_vrEyngZNWASHSioRz8Lx0Cr_b4bCRrHjSo15amxb5_w"

BASE = "https://api.sifting.io"
WS_URL = "wss://stream.sifting.io/ws/v1"

RISK_USD = float(os.getenv("RISK_USD", "0.50"))
MIN_RR = float(os.getenv("MIN_RR", "1.5"))
MAX_AGE = int(os.getenv("MAX_QUOTE_AGE_SECONDS", "30"))
MAX_SPREAD = float(os.getenv("MAX_SPREAD", "1.00"))
POLL = int(os.getenv("POLL_CANDLES_SECONDS", "30"))

app = FastAPI(
    title="KING OF GOLD API",
    version="1.0.3"
)

# =====================================================
# CORS
# =====================================================

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "https://linus-2.github.io"
    ],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

WEB = Path(__file__).resolve().parent

clients: set[WebSocket] = set()

state = {
    "status": "STARTING",
    "symbol": "XAUUSD",
    "bid": None,
    "ask": None,
    "last": None,
    "spread": None,
    "quote_time": None,
    "quote_age": None,
    "bias": "UNKNOWN",
    "setup": None,
    "signal": None,
    "last_error": None,
    "updated": None,
    "risk_usd": RISK_USD
}

candles = {
    "1h": [],
    "15m": [],
    "5m": []
}

active_setup = None
last_signal_id = None


# =====================================================
# UTILITIES
# =====================================================

def utc_now():
    return datetime.now(timezone.utc).isoformat()


async def broadcast():
    dead = []

    payload = json.dumps({
        "type": "state",
        "data": state
    })

    for ws in list(clients):
        try:
            await ws.send_text(payload)
        except Exception:
            dead.append(ws)

    for ws in dead:
        clients.discard(ws)


async def notify(message: str):
    token = os.getenv("TELEGRAM_BOT_TOKEN")
    chat = os.getenv("TELEGRAM_CHAT_ID")

    if not token or not chat:
        return

    try:
        async with httpx.AsyncClient(timeout=10) as c:
            response = await c.post(
                f"https://api.telegram.org/bot{token}/sendMessage",
                json={
                    "chat_id": chat,
                    "text": message
                }
            )

            response.raise_for_status()

    except Exception as e:
        state["last_error"] = f"Telegram: {e}"


# =====================================================
# HISTORICAL DATA PARSING
# =====================================================

def rows_from_payload(data: Any):
    if isinstance(data, list):
        return data

    if isinstance(data, dict):
        for key in ("bars", "data", "results", "items"):
            value = data.get(key)

            if isinstance(value, list):
                return value

            if isinstance(value, dict):
                result = rows_from_payload(value)

                if result:
                    return result

    return []


def normalize_bar(x):
    if isinstance(x, list) and len(x) >= 5:
        try:
            return {
                "t": x[0],
                "o": float(x[1]),
                "h": float(x[2]),
                "l": float(x[3]),
                "c": float(x[4]),
                "v": float(x[5]) if len(x) > 5 else 0
            }
        except (TypeError, ValueError):
            return None

    if not isinstance(x, dict):
        return None

    def pick(*keys):
        for key in keys:
            if key in x:
                return x[key]
        return None

    try:
        return {
            "t": pick("t", "time", "timestamp", "ts"),
            "o": float(pick("o", "open")),
            "h": float(pick("h", "high")),
            "l": float(pick("l", "low")),
            "c": float(pick("c", "close")),
            "v": float(pick("v", "volume") or 0)
        }

    except (TypeError, ValueError):
        return None


# =====================================================
# HTTP API REQUEST
# =====================================================

async def get_json(path, params=None):

    if (
        not KEY
        or KEY == "INSERT_YOUR_NEW_SIFTINGIO_KEY_HERE"
    ):
        raise RuntimeError(
            "SIFTINGIO API key is not configured"
        )

    async with httpx.AsyncClient(timeout=20) as c:

        response = await c.get(
            BASE + path,
            params=params,
            headers={
                "X-API-Key": KEY,
                "Accept": "application/json",
                "Accept-Encoding": "gzip"
            }
        )

        if response.is_error:
            raise RuntimeError(
                f"SiftingIO HTTP {response.status_code}: "
                f"{response.text[:1000]}"
            )

        try:
            return response.json()

        except ValueError:
            raise RuntimeError(
                "SiftingIO returned invalid JSON"
            )


# =====================================================
# HISTORICAL CANDLE FETCHER
# =====================================================

async def fetch_bars(interval):

    end = datetime.now(timezone.utc)
    start = end - timedelta(days=30)

    params = {
        "start": start.strftime("%Y-%m-%d"),
        "end": end.strftime("%Y-%m-%d"),
        "interval": interval,
        "limit": 200
    }

    data = await get_json(
        "/v1/hist/commodities/XAUUSD/bars",
        params
    )

    parsed = [
        normalize_bar(x)
        for x in rows_from_payload(data)
    ]

    parsed = [
        x for x in parsed
        if x is not None
    ]

    parsed.sort(key=lambda x: str(x["t"]))

    if not parsed:
        raise RuntimeError(
            f"No parseable {interval} candles returned by SiftingIO"
        )

    candles[interval] = parsed

    return parsed


# =====================================================
# TECHNICAL INDICATORS
# =====================================================

def ema(values, period):

    if len(values) < period:
        return None

    k = 2 / (period + 1)

    value = sum(values[:period]) / period

    for x in values[period:]:
        value = x * k + value * (1 - k)

    return value


def atr(bars, period=14):

    if len(bars) < period + 1:
        return None

    ranges = []

    for i in range(1, len(bars)):

        current = bars[i]
        previous = bars[i - 1]

        ranges.append(max(
            current["h"] - current["l"],
            abs(current["h"] - previous["c"]),
            abs(current["l"] - previous["c"])
        ))

    return sum(ranges[-period:]) / period


# =====================================================
# SNIPER SETUP ENGINE
# =====================================================

def build_setup():

    global active_setup

    h1 = candles["1h"]
    m15 = candles["15m"]
    m5 = candles["5m"]

    if min(len(h1), len(m15), len(m5)) < 55:

        state["bias"] = "INSUFFICIENT HISTORY"
        state["setup"] = None
        active_setup = None

        return

    closes = [b["c"] for b in h1]

    e20 = ema(closes, 20)
    e50 = ema(closes, 50)

    bias = (
        "BULLISH"
        if e20 is not None
        and e50 is not None
        and e20 > e50
        and closes[-1] > e20

        else "BEARISH"
        if e20 is not None
        and e50 is not None
        and e20 < e50
        and closes[-1] < e20

        else "NEUTRAL"
    )

    state["bias"] = bias

    if bias == "NEUTRAL":

        active_setup = None
        state["setup"] = None

        return

    recent = m15[-12:-1]
    last = m15[-1]

    prior_low = min(x["l"] for x in recent)
    prior_high = max(x["h"] for x in recent)

    long_ok = (
        bias == "BULLISH"
        and last["l"] < prior_low
        and last["c"] > max(
            x["h"] for x in recent[-5:]
        )
    )

    short_ok = (
        bias == "BEARISH"
        and last["h"] > prior_high
        and last["c"] < min(
            x["l"] for x in recent[-5:]
        )
    )

    if not long_ok and not short_ok:

        active_setup = None
        state["setup"] = None

        return

    direction = "BUY" if long_ok else "SELL"

    gap = None

    for i in range(max(2, len(m5) - 8), len(m5)):

        a = m5[i - 2]
        b = m5[i - 1]
        c = m5[i]

        if direction == "BUY" and c["l"] > a["h"]:
            gap = (a["h"], c["l"])

        elif direction == "SELL" and c["h"] < a["l"]:
            gap = (c["h"], a["l"])

    if not gap:

        active_setup = None
        state["setup"] = None

        return

    entry = round(
        (gap[0] + gap[1]) / 2,
        2
    )

    volatility = atr(m5) or (gap[1] - gap[0])

    sweep_extreme = (
        min(x["l"] for x in m15[-12:])
        if direction == "BUY"
        else max(x["h"] for x in m15[-12:])
    )

    buffer = max(
        volatility * 0.15,
        0.15
    )

    sl = (
        round(sweep_extreme - buffer, 2)
        if direction == "BUY"
        else round(sweep_extreme + buffer, 2)
    )

    distance = abs(entry - sl)

    if distance <= 0:
        return

    tp1 = round(
        entry
        + (1 if direction == "BUY" else -1)
        * distance * 1.5,
        2
    )

    tp2 = round(
        entry
        + (1 if direction == "BUY" else -1)
        * distance * 2.5,
        2
    )

    active_setup = {
        "direction": direction,
        "entry": entry,
        "sl": sl,
        "tp1": tp1,
        "tp2": tp2,
        "risk_distance": round(distance, 2),
        "rr1": 1.5,
        "rr2": 2.5,
        "created": utc_now(),
        "status": "WAITING",
        "gap": [
            round(gap[0], 2),
            round(gap[1], 2)
        ]
    }

    state["setup"] = active_setup


# =====================================================
# ENTRY MONITOR
# =====================================================

async def evaluate_tick():

    global active_setup, last_signal_id

    if not active_setup:
        return

    bid = state["bid"]
    ask = state["ask"]

    if bid is None or ask is None:
        return

    age = state["quote_age"]
    spread = state["spread"]

    if (
        age is None
        or age > MAX_AGE
        or spread is None
        or spread > MAX_SPREAD
    ):

        active_setup["status"] = (
            "WAITING — FEED/SPREAD FILTER"
        )

        return

    direction = active_setup["direction"]

    price = (
        ask
        if direction == "BUY"
        else bid
    )

    if (
        direction == "BUY"
        and price <= active_setup["sl"]
    ) or (
        direction == "SELL"
        and price >= active_setup["sl"]
    ):

        active_setup = None
        state["setup"] = None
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

    signal_id = (
        f"{direction}-{active_setup['created']}"
    )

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

    if (
        not KEY
        or KEY == "INSERT_YOUR_NEW_SIFTINGIO_KEY_HERE"
    ):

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
                                if bid is not None
                                and ask is not None
                                else None
                            )
                        )

                        state["spread"] = (
                            round(ask - bid, 3)
                            if ask is not None
                            and bid is not None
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
