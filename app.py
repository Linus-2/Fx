
import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any
from urllib.parse import quote

import httpx
import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

# =========================================================
# KING OF GOLD — XAU/USD SIGNAL DESK
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
log = logging.getLogger("king-of-gold")

# =========================================================
# CONFIGURATION
# =========================================================

# Prefer a Render environment variable.
# Alternatively, paste your NEW key between the quotation marks.
API_KEY = os.getenv(
    "SIFTING_API_KEY",
    "Sft_vrEyngZNWASHSioRz8Lx0Cr_b4bCRrHjSo15amxb5_w",
).strip()

API_BASE = "https://api.sifting.io"
WS_URL = "wss://stream.sifting.io/ws/v1"

SYMBOL = "XAUUSD"
PRODUCT = "com"

EQUITY_USD = 50.0
RISK_PERCENT = 1.0
MIN_RR = 1.5

POLL_SECONDS = 30
MAX_QUOTE_AGE = 15
MAX_SPREAD = 1.00

TELEGRAM_BOT_TOKEN = os.getenv(
    "TELEGRAM_BOT_TOKEN", ""
).strip()

TELEGRAM_CHAT_ID = os.getenv(
    "TELEGRAM_CHAT_ID", ""
).strip()

# =========================================================
# STATE
# =========================================================

clients: set[WebSocket] = set()

feed_connected = False
feed_authenticated = False
last_signal_key: str | None = None

http_client: httpx.AsyncClient | None = None

state: dict[str, Any] = {
    "ok": True,
    "status": "STARTING",
    "symbol": SYMBOL,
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
    "risk_usd": round(
        EQUITY_USD * RISK_PERCENT / 100, 2
    ),
    "equity_usd": EQUITY_USD,
    "risk_percent": RISK_PERCENT,
    "websocket_connected": False,
    "websocket_authenticated": False,
}

candles: dict[str, list[dict[str, float]]] = {
    "5m": [],
    "15m": [],
    "1h": [],
}


# =========================================================
# HELPERS
# =========================================================

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def set_error(message: str | None) -> None:
    state["last_error"] = message
    state["updated"] = utc_now()


def number(value: Any) -> float | None:
    try:
        result = float(value)

        if result != result or abs(result) == float("inf"):
            return None

        return result

    except (TypeError, ValueError):
        return None


def update_feed_flags() -> None:
    state["websocket_connected"] = feed_connected
    state["websocket_authenticated"] = feed_authenticated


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


# =========================================================
# TELEGRAM
# =========================================================

async def telegram_alert(message: str) -> None:
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return

    url = (
        "https://api.telegram.org/"
        f"bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    )

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.post(
                url,
                json={
                    "chat_id": TELEGRAM_CHAT_ID,
                    "text": message,
                },
            )

            response.raise_for_status()

    except Exception as exc:
        log.warning(
            "Telegram notification failed: %s",
            exc,
        )


# =========================================================
# MARKET DATA — REST CANDLES
# =========================================================

async def fetch_candles(
    interval: str,
) -> list[dict[str, float]]:

    if not API_KEY or API_KEY.startswith(
        "PASTE_YOUR_NEW_"
    ):
        raise RuntimeError(
            "SiftingIO API key is not configured"
        )

    if http_client is None:
        raise RuntimeError(
            "HTTP client is not initialized"
        )

    url = (
        f"{API_BASE}/v1/hist/commodities/"
        f"{SYMBOL}/bars"
    )

    headers = {
        "X-API-Key": API_KEY,
        "Accept": "application/json",
        "Accept-Encoding": "gzip",
    }

    start_date = datetime.fromtimestamp(
        time.time() - (60 * 86400),
        timezone.utc,
    ).date().isoformat()

    params = {
        "start": start_date,
        "interval": interval,
        "limit": 200,
    }

    response = await http_client.get(
        url,
        headers=headers,
        params=params,
    )

    if response.status_code == 401:
        raise RuntimeError(
            "SiftingIO rejected REST authentication (401). "
            "Check the API key and required authentication."
        )

    if response.status_code == 403:
        raise RuntimeError(
            "SiftingIO denied access (403). "
            "Check commodities data permissions."
        )

    response.raise_for_status()

    payload = response.json()

    rows = payload

    if isinstance(payload, dict):
        rows = (
            payload.get("data")
            or payload.get("bars")
            or payload.get("results")
            or payload.get("candles")
            or []
        )

    if not isinstance(rows, list):
        raise RuntimeError(
            "Unexpected candle response: "
            f"{str(payload)[:300]}"
        )

    result = []

    for item in rows:
        if not isinstance(item, dict):
            continue

        high = number(
            item.get("high", item.get("h"))
        )
        low = number(
            item.get("low", item.get("l"))
        )
        open_price = number(
            item.get("open", item.get("o"))
        )
        close = number(
            item.get("close", item.get("c"))
        )

        if None in (
            high,
            low,
            open_price,
            close,
        ):
            continue

        result.append({
            "open": open_price,
            "high": high,
            "low": low,
            "close": close,
        })

    log.info(
        "Loaded %s candles for %s",
        len(result),
        interval,
    )

    return result


# =========================================================
# CANDLE MONITOR
# =========================================================

async def candle_loop() -> None:
    while True:
        try:
            if not API_KEY or API_KEY.startswith(
                "PASTE_YOUR_NEW_"
            ):
                state["status"] = "CONFIG REQUIRED"
                set_error(
                    "SiftingIO API key is not configured"
                )

                await broadcast()
                await asyncio.sleep(POLL_SECONDS)
                continue

            candles["5m"] = await fetch_candles("5m")
            candles["15m"] = await fetch_candles("15m")
            candles["1h"] = await fetch_candles("1h")

            evaluate_market()

            if state["bid"] is not None:
                monitor_entry()

            # Do not erase an active connection error.
            set_error(None)

        except httpx.HTTPStatusError as exc:
            body = exc.response.text[:500]

            set_error(
                f"Market data HTTP "
                f"{exc.response.status_code}: {body}"
            )

            log.exception("Candle request failed")

        except Exception as exc:
            set_error(str(exc))
            log.exception("Candle processing failed")

        await broadcast()
        await asyncio.sleep(POLL_SECONDS)


# =========================================================
# INDICATORS
# =========================================================

def ema(
    values: list[float],
    period: int,
) -> float | None:

    if len(values) < period:
        return None

    multiplier = 2 / (period + 1)

    result = sum(values[:period]) / period

    for value in values[period:]:
        result = (
            value * multiplier
            + result * (1 - multiplier)
        )

    return result


def market_bias() -> str:
    closes = [
        candle["close"]
        for candle in candles["1h"]
    ]

    if len(closes) < 60:
        return "UNKNOWN"

    fast = ema(closes, 20)
    slow = ema(closes, 50)

    if fast is None or slow is None:
        return "UNKNOWN"

    if fast > slow:
        return "BULLISH"

    if fast < slow:
        return "BEARISH"

    return "NEUTRAL"


# =========================================================
# MARKET STRUCTURE
# =========================================================

def liquidity_sweep(
    direction: str,
) -> tuple[bool, float | None]:

    data = candles["15m"]

    if len(data) < 10:
        return False, None

    previous = data[-7:-1]
    latest = data[-1]

    if direction == "BUY":
        liquidity = min(
            candle["low"]
            for candle in previous
        )

        swept = (
            latest["low"] < liquidity
            and latest["close"] > liquidity
        )

        return swept, liquidity

    liquidity = max(
        candle["high"]
        for candle in previous
    )

    swept = (
        latest["high"] > liquidity
        and latest["close"] < liquidity
    )

    return swept, liquidity


def find_fvg(
    direction: str,
) -> tuple[float, float] | None:

    data = candles["5m"]

    if len(data) < 5:
        return None

    for index in range(
        len(data) - 1,
        1,
        -1,
    ):

        first = data[index - 2]
        third = data[index]

        if direction == "BUY":
            if third["low"] > first["high"]:
                return (
                    first["high"],
                    third["low"],
                )

        else:
            if third["high"] < first["low"]:
                return (
                    third["high"],
                    first["low"],
                )

    return None


# =========================================================
# SETUP BUILDER
# =========================================================

def build_setup() -> dict[str, Any] | None:
    global last_signal_key

    bias = market_bias()
    state["bias"] = bias

    if bias not in ("BULLISH", "BEARISH"):
        return None

    direction = (
        "BUY"
        if bias == "BULLISH"
        else "SELL"
    )

    swept, liquidity = liquidity_sweep(direction)

    if not swept or liquidity is None:
        return None

    fvg = find_fvg(direction)

    if fvg is None:
        return None

    zone_low, zone_high = sorted(fvg)

    entry = (zone_low + zone_high) / 2

    data = candles["5m"][-20:]

    if not data:
        return None

    if direction == "BUY":
        sl = min(
            liquidity,
            min(candle["low"] for candle in data),
        ) - 0.20

        risk = entry - sl

        if risk <= 0:
            return None

        tp1 = entry + risk * 1.5
        tp2 = entry + risk * 2.5

    else:
        sl = max(
            liquidity,
            max(candle["high"] for candle in data),
        ) + 0.20

        risk = sl - entry

        if risk <= 0:
            return None

        tp1 = entry - risk * 1.5
        tp2 = entry - risk * 2.5

    rr1 = abs(tp1 - entry) / risk
    rr2 = abs(tp2 - entry) / risk

    if rr1 < MIN_RR:
        return None

    setup_key = (
        f"{direction}:"
        f"{round(entry, 2)}:"
        f"{round(sl, 2)}"
    )

    if setup_key == last_signal_key:
        return None

    return {
        "direction": direction,
        "entry": round(entry, 2),
        "sl": round(sl, 2),
        "tp1": round(tp1, 2),
        "tp2": round(tp2, 2),
        "rr1": round(rr1, 2),
        "rr2": round(rr2, 2),
        "status": "WAITING FOR ENTRY",
        "created": utc_now(),
        "setup_key": setup_key,
    }


def evaluate_market() -> None:
    existing = state.get("setup")

    if existing:
        return

    setup = build_setup()

    if setup:
        state["setup"] = setup
        state["status"] = "WAITING FOR SNIPER ENTRY"

        log.info(
            "New %s setup at %.2f",
            setup["direction"],
            setup["entry"],
        )

    else:
        if feed_authenticated and state.get("last"):
            state["status"] = "LIVE — SCANNING"
        else:
            state["status"] = "SCANNING"


# =========================================================
# ENTRY MONITOR
# =========================================================

def monitor_entry() -> None:
    global last_signal_key

    setup = state.get("setup")

    if not setup:
        return

    bid = number(state.get("bid"))
    ask = number(state.get("ask"))

    if bid is None or ask is None:
        return

    if setup["direction"] == "BUY":

        if bid <= setup["sl"]:
            last_signal_key = setup.get("setup_key")
            state["setup"] = None
            state["status"] = "SETUP INVALIDATED"

            log.warning("BUY setup invalidated")
            return

        reached = ask <= setup["entry"]

    else:

        if ask >= setup["sl"]:
            last_signal_key = setup.get("setup_key")
            state["setup"] = None
            state["status"] = "SETUP INVALIDATED"

            log.warning("SELL setup invalidated")
            return

        reached = bid >= setup["entry"]

    if not reached:
        state["status"] = "WAITING FOR SNIPER ENTRY"
        return

    quote_age = state.get("quote_age")
    spread = state.get("spread")

    if quote_age is None or quote_age > MAX_QUOTE_AGE:
        state["status"] = "WAITING — STALE QUOTE"
        return

    if spread is None or spread > MAX_SPREAD:
        state["status"] = "WAITING — SPREAD TOO HIGH"
        return

    signal = {
        "direction": setup["direction"],
        "entry": setup["entry"],
        "sl": setup["sl"],
        "tp1": setup["tp1"],
        "tp2": setup["tp2"],
        "rr1": setup["rr1"],
        "rr2": setup["rr2"],
        "triggered": utc_now(),
        "status": "TRIGGERED",
    }

    state["signal"] = signal

    last_signal_key = setup.get("setup_key")

    state["setup"] = None
    state["status"] = "SIGNAL TRIGGERED"

    log.info(
        "SIGNAL TRIGGERED: %s at %.2f",
        signal["direction"],
        signal["entry"],
    )

    message = (
        "KING OF GOLD — XAU/USD\n"
        f"{signal['direction']}\n"
        f"ENTRY: {signal['entry']}\n"
        f"STOP LOSS: {signal['sl']}\n"
        f"TP1: {signal['tp1']}\n"
        f"TP2: {signal['tp2']}\n"
        f"RR: {signal['rr1']} / {signal['rr2']}\n"
        "Signal only — verify broker pricing."
    )

    asyncio.create_task(
        telegram_alert(message)
    )


# =========================================================
# WEBSOCKET MARKET FEED
# =========================================================

async def websocket_feed() -> None:
    global feed_connected
    global feed_authenticated

    while True:

        if not API_KEY or API_KEY.startswith(
            "PASTE_YOUR_NEW_"
        ):
            await asyncio.sleep(5)
            continue

        try:
            log.info(
                "Connecting to SiftingIO market feed"
            )

            # API key passed in the WebSocket URL.
            ws_key = quote(API_KEY, safe="")

            authenticated_url = (
                f"{WS_URL}?key={ws_key}"
            )

            async with websockets.connect(
                authenticated_url,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=10,
                open_timeout=20,
            ) as ws:

                feed_connected = True
                feed_authenticated = False

                update_feed_flags()

                state["status"] = "AUTHENTICATING"
                set_error(None)

                await broadcast()

                log.info(
                    "WebSocket transport connected; "
                    "waiting for authentication acknowledgement"
                )

                async for raw in ws:

                    try:
                        message = json.loads(raw)
                    except json.JSONDecodeError:
                        log.warning(
                            "Received non-JSON WebSocket message"
                        )
                        continue

                    if not isinstance(message, dict):
                        continue

                    # Authentication acknowledgement.
                    if message.get("f") == "ack":

                        if not feed_authenticated:

                            feed_authenticated = True
                            update_feed_flags()

                            log.info(
                                "SiftingIO authentication acknowledged"
                            )

                            await ws.send(json.dumps({
                                "op": "subscribe",
                                "product": PRODUCT,
                                "symbols": [SYMBOL],
                            }))

                            state["status"] = (
                                "AUTHENTICATED — WAITING FOR TICKS"
                            )

                            await broadcast()

                        continue

                    # Provider errors.
                    if message.get("error"):

                        raise RuntimeError(
                            "SiftingIO feed error: "
                            f"{message['error']}"
                        )

                    # Ignore messages for another symbol.
                    if message.get("s") not in (
                        SYMBOL,
                        None,
                    ):
                        continue

                    bid = number(message.get("b"))
                    ask = number(message.get("a"))
                    last = number(message.get("p"))

                    if bid is None or ask is None:
                        continue

                    if bid <= 0 or ask <= 0 or ask < bid:
                        continue

                    if not feed_authenticated:
                        continue

                    state["bid"] = bid
                    state["ask"] = ask

                    state["last"] = (
                        last
                        if last is not None
                        else (bid + ask) / 2
                    )

                    state["spread"] = round(
                        ask - bid,
                        4,
                    )

                    timestamp = number(
                        message.get("t")
                    )

                    if timestamp:

                        if timestamp > 10_000_000_000:
                            timestamp /= 1000

                        state["quote_time"] = timestamp

                        state["quote_age"] = max(
                            0,
                            time.time() - timestamp,
                        )

                    else:

                        state["quote_time"] = time.time()
                        state["quote_age"] = 0

                    state["status"] = (
                        "LIVE — SCANNING"
                    )

                    if state.get("setup"):
                        monitor_entry()

                    state["updated"] = utc_now()

                    await broadcast()

        except asyncio.CancelledError:
            raise

        except Exception as exc:

            log.exception(
                "SiftingIO WebSocket disconnected"
            )

            set_error(str(exc))

        finally:

            feed_connected = False
            feed_authenticated = False

            update_feed_flags()

            if state["status"] not in (
                "SIGNAL TRIGGERED",
                "SETUP INVALIDATED",
            ):
                state["status"] = "FEED DISCONNECTED"

            await broadcast()

        await asyncio.sleep(5)


# =========================================================
# FASTAPI LIFESPAN
# =========================================================

@asynccontextmanager
async def lifespan(app: FastAPI):

    global http_client

    http_client = httpx.AsyncClient(
        timeout=httpx.Timeout(20),
    )

    tasks = [
        asyncio.create_task(websocket_feed()),
        asyncio.create_task(candle_loop()),
    ]

    log.info("KING OF GOLD backend started")

    try:
        yield

    finally:

        for task in tasks:
            task.cancel()

        await asyncio.gather(
            *tasks,
            return_exceptions=True,
        )

        if http_client:
            await http_client.aclose()


# =========================================================
# APPLICATION
# =========================================================

app = FastAPI(
    title="KING OF GOLD",
    description=(
        "XAU/USD market monitoring and signal dashboard"
    ),
    version="2.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "https://linus-2.github.io",
        "http://localhost",
        "http://127.0.0.1",
    ],
    allow_credentials=False,
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


# =========================================================
# HTTP ROUTES
# =========================================================

@app.get("/")
async def home():

    return {
        "name": "KING OF GOLD",
        "symbol": SYMBOL,
        "status": state["status"],
        "message": (
            "XAU/USD signal backend is running"
        ),
    }


@app.get("/health")
async def health():

    configured = bool(
        API_KEY
        and not API_KEY.startswith("PASTE_YOUR_NEW_")
    )

    return {
        "ok": True,
        "status": state["status"],
        "api_key_configured": configured,
        "websocket_connected": feed_connected,
        "websocket_authenticated": feed_authenticated,
        "live_quote_received": (
            state["quote_time"] is not None
        ),
        "last_error": state["last_error"],
        "updated": state["updated"],
    }


@app.get("/api/state")
async def api_state():

    result = dict(state)

    if result.get("quote_time"):

        result["quote_age"] = max(
            0,
            time.time() - result["quote_time"],
        )

    return result


@app.get("/quote")
async def quote_data():

    return {
        "symbol": SYMBOL,
        "bid": state["bid"],
        "ask": state["ask"],
        "last": state["last"],
        "spread": state["spread"],
        "quote_age": state["quote_age"],
    }


@app.get("/signal")
async def signal():

    return {
        "setup": state["setup"],
        "signal": state["signal"],
        "bias": state["bias"],
        "status": state["status"],
    }


@app.get("/api/candles")
async def api_candles():

    return candles


# =========================================================
# DASHBOARD WEBSOCKET
# =========================================================

@app.websocket("/ws")
async def dashboard_websocket(
    ws: WebSocket,
):

    await ws.accept()
    clients.add(ws)

    try:

        await ws.send_text(
            json.dumps({
                "type": "state",
                "data": state,
            })
        )

        while True:
            await ws.receive_text()

    except WebSocketDisconnect:
        clients.discard(ws)

    except Exception:
        clients.discard(ws)


# =========================================================
# END
# =========================================================
