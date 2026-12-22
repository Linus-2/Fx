import asyncio
import logging
import os
import time
from contextlib import asynccontextmanager
from typing import Any, Literal

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("king_of_gold")

SIFTING_API_KEY = os.getenv("sft_vrEyngZNWASHSioRz8Lx0Cr_b4bCRrHjSo15amxb5_w", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
ALLOWED_ORIGINS = [
    origin.strip()
    for origin in os.getenv("ALLOWED_ORIGINS", "*").split(",")
    if origin.strip()
]

COOLDOWN_SECONDS = 900
BASE_EQUITY = 50.0
RISK_FRACTION = 0.01  # $0.50 per trade at $50 equity

state: dict[str, Any] = {
    "last_quote": None,
    "last_signal": None,
    "last_alert_ts": 0.0,
    "ws_connected": False,
}


class SignalResponse(BaseModel):
    symbol: str = "XAU/USD"
    side: Literal["BUY", "SELL", "HOLD"]
    entry: float | None = None
    stop_loss: float | None = None
    take_profit: float | None = None
    risk_usd: float = round(BASE_EQUITY * RISK_FRACTION, 2)
    reason: str


async def send_telegram_alert(message: str) -> None:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    now = time.time()
    if now - float(state["last_alert_ts"]) < COOLDOWN_SECONDS:
        return

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": message}
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(url, json=payload)
            resp.raise_for_status()
            state["last_alert_ts"] = now
    except httpx.HTTPError as exc:
        logger.warning("Telegram alert failed: %s", exc)


async def fetch_rest_quote(asset: str = "fx", symbol: str = "XAUUSD") -> dict[str, Any]:
    if not SIFTING_API_KEY:
        raise HTTPException(status_code=503, detail="SIFTING_API_KEY is not configured")

    url = f"https://api.sifting.io/v1/last/quote/{asset}/{symbol}"
    headers = {"X-API-Key": SIFTING_API_KEY}
    async with httpx.AsyncClient(timeout=10.0) as client:
        resp = await client.get(url, headers=headers)
        resp.raise_for_status()
        data = resp.json()
        state["last_quote"] = data
        return data


def compute_signal(price: float | None, atr: float = 2.0) -> SignalResponse:
    if price is None:
        return SignalResponse(side="HOLD", reason="No price available yet")

    risk_usd = round(BASE_EQUITY * RISK_FRACTION, 2)
    stop_distance = max(atr, 0.5)
    target_distance = stop_distance * 1.5

    # Replace this placeholder with your real H1/M5 EMA + RSI evaluation
    signal = SignalResponse(
        side="HOLD",
        entry=round(price, 2),
        stop_loss=round(price - stop_distance, 2),
        take_profit=round(price + target_distance, 2),
        risk_usd=risk_usd,
        reason="Awaiting confirmed H1 bias and M5 EMA/RSI setup",
    )
    state["last_signal"] = signal.model_dump()
    return signal


async def ws_keepalive_loop() -> None:
    """Placeholder background loop so Render stays clean without crashing on startup."""
    backoff = 2.0
    while True:
        try:
            state["ws_connected"] = False
            await asyncio.sleep(55.0)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.warning("Stream loop error: %s", exc)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2.0, 60.0)


@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(ws_keepalive_loop())
    try:
        yield
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


app = FastAPI(title="King of Gold Signal Desk", lifespan=lifespan)

allow_wildcard = ALLOWED_ORIGINS == ["*"]
app.add_middleware(
    CORSMiddleware,
    allow_origins=ALLOWED_ORIGINS,
    allow_credentials=not allow_wildcard,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/health")
async def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "ws_connected": state["ws_connected"],
        "has_api_key": bool(SIFTING_API_KEY),
    }


@app.get("/quote")
async def get_quote() -> dict[str, Any]:
    return await fetch_rest_quote()


@app.get("/signal", response_model=SignalResponse)
async def get_signal() -> SignalResponse:
    quote = state.get("last_quote") or {}
    raw_price = quote.get("price") or quote.get("mid") or quote.get("ask")
    price = float(raw_price) if isinstance(raw_price, (int, float)) else None
    signal = compute_signal(price)
    if signal.side in ("BUY", "SELL"):
        await send_telegram_alert(
            f"{signal.side} XAU/USD @ {signal.entry} | SL {signal.stop_loss} | TP {signal.take_profit}"
        )
    return signal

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
