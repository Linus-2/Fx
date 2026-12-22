import os, asyncio, json, time, statistics
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
import httpx, websockets
from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

load_dotenv()
KEY = os.getenv("SIFTING_API_KEY", "").strip()
BASE = "https://api.sifting.io"
WS_URL = "wss://stream.sifting.io/ws/v1"
RISK_USD = float(os.getenv("RISK_USD", "0.50"))
MIN_RR = float(os.getenv("MIN_RR", "1.5"))
MAX_AGE = int(os.getenv("MAX_QUOTE_AGE_SECONDS", "30"))
MAX_SPREAD = float(os.getenv("MAX_SPREAD", "1.00"))
POLL = int(os.getenv("POLL_CANDLES_SECONDS", "30"))

app = FastAPI(title="KING OF GOLD API", version="1.0.0")
WEB = Path(__file__).resolve().parent.parent / "web"
app.mount("/static", StaticFiles(directory=WEB), name="static")
clients: set[WebSocket] = set()
state = {
    "status": "STARTING", "symbol": "XAUUSD", "bid": None, "ask": None,
    "last": None, "spread": None, "quote_time": None, "quote_age": None,
    "bias": "UNKNOWN", "setup": None, "signal": None, "last_error": None,
    "updated": None, "risk_usd": RISK_USD
}
candles = {"1h": [], "15m": [], "5m": []}
active_setup = None
last_signal_id = None

def utc_now():
    return datetime.now(timezone.utc).isoformat()

async def broadcast():
    dead = []
    payload = json.dumps({"type":"state", "data":state})
    for ws in list(clients):
        try: await ws.send_text(payload)
        except Exception: dead.append(ws)
    for ws in dead: clients.discard(ws)

async def notify(message: str):
    token, chat = os.getenv("TELEGRAM_BOT_TOKEN"), os.getenv("TELEGRAM_CHAT_ID")
    if not token or not chat: return
    try:
        async with httpx.AsyncClient(timeout=10) as c:
            await c.post(f"https://api.telegram.org/bot{token}/sendMessage",
                         json={"chat_id":chat, "text":message})
    except Exception as e:
        state["last_error"] = f"Telegram: {e}"

def rows_from_payload(data: Any):
    if isinstance(data, list): return data
    if isinstance(data, dict):
        for k in ("bars","data","results","items"):
            if isinstance(data.get(k), list): return data[k]
        # Some APIs wrap data under result
        if isinstance(data.get("data"), dict):
            return rows_from_payload(data["data"])
    return []

def normalize_bar(x):
    if isinstance(x, list) and len(x) >= 5:
        vals = x
        return {"t": vals[0], "o":float(vals[1]),"h":float(vals[2]),
                "l":float(vals[3]),"c":float(vals[4]),"v":float(vals[5]) if len(vals)>5 else 0}
    if not isinstance(x, dict): return None
    def pick(*keys):
        for k in keys:
            if k in x: return x[k]
        return None
    try:
        return {"t":pick("t","time","timestamp","ts"), "o":float(pick("o","open")),
                "h":float(pick("h","high")), "l":float(pick("l","low")),
                "c":float(pick("c","close")), "v":float(pick("v","volume") or 0)}
    except (TypeError, ValueError): return None

async def get_json(path, params=None):
    if not KEY: raise RuntimeError("Missing SIFTING_API_KEY in backend/.env")
    async with httpx.AsyncClient(timeout=15) as c:
        r = await c.get(BASE + path, params=params, headers={"X-API-Key":KEY, "Accept-Encoding":"gzip"})
        r.raise_for_status()
        return r.json()

async def fetch_bars(interval):
    data = await get_json(f"/v1/hist/commodities/XAUUSD/bars", {"interval":interval, "limit":200})
    parsed = [normalize_bar(x) for x in rows_from_payload(data)]
    parsed = [x for x in parsed if x and x["c"] is not None]
    parsed.sort(key=lambda x: str(x["t"]))
    if not parsed: raise RuntimeError(f"No parseable {interval} bars. Inspect SiftingIO response schema.")
    candles[interval] = parsed
    return parsed

def ema(values, period):
    if len(values) < period: return None
    k=2/(period+1); val=sum(values[:period])/period
    for x in values[period:]: val=x*k+val*(1-k)
    return val

def atr(bars, period=14):
    if len(bars)<period+1: return None
    trs=[]
    for i in range(1,len(bars)):
        b,prev=bars[i],bars[i-1]
        trs.append(max(b["h"]-b["l"], abs(b["h"]-prev["c"]), abs(b["l"]-prev["c"])))
    return sum(trs[-period:])/period

def build_setup():
    global active_setup
    h1, m15, m5 = candles["1h"], candles["15m"], candles["5m"]
    if min(len(h1),len(m15),len(m5)) < 55:
        state["bias"]="INSUFFICIENT HISTORY"; state["setup"]=None; active_setup=None; return
    closes=[b["c"] for b in h1]
    e20,e50=ema(closes,20),ema(closes,50)
    bias="BULLISH" if e20 and e50 and e20>e50 and closes[-1]>e20 else "BEARISH" if e20 and e50 and e20<e50 and closes[-1]<e20 else "NEUTRAL"
    state["bias"]=bias
    if bias=="NEUTRAL": active_setup=None; state["setup"]=None; return
    # M15 sweep of prior 10-bar extreme followed by close through recent opposing swing.
    recent=m15[-12:-1]; last=m15[-1]
    prior_low=min(x["l"] for x in recent); prior_high=max(x["h"] for x in recent)
    long_ok = bias=="BULLISH" and last["l"]<prior_low and last["c"]>max(x["h"] for x in recent[-5:])
    short_ok = bias=="BEARISH" and last["h"]>prior_high and last["c"]<min(x["l"] for x in recent[-5:])
    if not (long_ok or short_ok):
        state["setup"]=None; active_setup=None; return
    direction="BUY" if long_ok else "SELL"
    # M5 three-candle FVG, newest closed bar; entry at gap midpoint.
    gap=None
    for i in range(max(2,len(m5)-8),len(m5)):
        a,b,c=m5[i-2],m5[i-1],m5[i]
        if direction=="BUY" and c["l"]>a["h"]: gap=(a["h"],c["l"])
        if direction=="SELL" and c["h"]<a["l"]: gap=(c["h"],a["l"])
    if not gap: state["setup"]=None; active_setup=None; return
    entry=round((gap[0]+gap[1])/2,2)
    vol=atr(m5) or (gap[1]-gap[0])
    sweep_extreme=min(x["l"] for x in m15[-12:]) if direction=="BUY" else max(x["h"] for x in m15[-12:])
    buffer=max(vol*0.15,0.15)
    sl=round(sweep_extreme-buffer,2) if direction=="BUY" else round(sweep_extreme+buffer,2)
    distance=abs(entry-sl)
    if distance<=0: return
    tp1=round(entry+(1 if direction=="BUY" else -1)*distance*1.5,2)
    tp2=round(entry+(1 if direction=="BUY" else -1)*distance*2.5,2)
    active_setup={"direction":direction,"entry":entry,"sl":sl,"tp1":tp1,"tp2":tp2,
                  "risk_distance":round(distance,2),"rr1":1.5,"rr2":2.5,
                  "created":utc_now(),"status":"WAITING","gap":[round(gap[0],2),round(gap[1],2)]}
    state["setup"]=active_setup

async def evaluate_tick():
    global active_setup, last_signal_id
    if not active_setup or state["bid"] is None or state["ask"] is None: return
    age=state.get("quote_age")
    if age is None or age>MAX_AGE or state["spread"] is None or state["spread"]>MAX_SPREAD:
        state["setup"]["status"]="WAITING — FEED/SPREAD FILTER"; return
    d=active_setup["direction"]; px=state["ask"] if d=="BUY" else state["bid"]
    # Invalidate if price has crossed the structural stop before entry.
    if (d=="BUY" and px<=active_setup["sl"]) or (d=="SELL" and px>=active_setup["sl"]):
        active_setup=None; state["setup"]=None; state["status"]="SCANNING"; return
    reached = px<=active_setup["entry"] if d=="BUY" else px>=active_setup["entry"]
    if reached:
        # Entry is activated only after the feed is fresh and spread acceptable.
        sig_id=f'{d}-{active_setup["created"]}'
        if sig_id != last_signal_id:
            last_signal_id=sig_id
            sig={**active_setup,"status":"ENTRY_TRIGGERED","trigger_price":round(px,2),
                 "triggered":utc_now(),"signal_id":sig_id}
            state["signal"]=sig; active_setup=None; state["setup"]=None; state["status"]="SIGNAL"
            await notify(f"KING OF GOLD — XAUUSD {d}\nEntry: {sig['entry']}\nSL: {sig['sl']}\nTP1: {sig['tp1']}\nTP2: {sig['tp2']}\nReference quote: {px}\nConfirm against broker quote before execution.")
    else:
        active_setup["status"]="WAITING FOR ENTRY"

async def websocket_feed():
    if not KEY:
        state["status"]="CONFIG REQUIRED"; state["last_error"]="Set SIFTING_API_KEY in backend/.env"; await broadcast(); return
    delay=2
    while True:
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20, close_timeout=5) as ws:
                await ws.send(json.dumps({"op":"auth","key":KEY}))
                ack=json.loads(await asyncio.wait_for(ws.recv(),timeout=8))
                if ack.get("f")!="ack": raise RuntimeError(f"WebSocket auth failed: {ack}")
                await ws.send(json.dumps({"op":"subscribe","product":"com","symbols":["XAUUSD"]}))
                state["status"]="LIVE"; state["last_error"]=None; delay=2
                async for raw in ws:
                    msg=json.loads(raw)
                    if msg.get("f")=="tick" and msg.get("s")=="XAUUSD":
                        state["bid"]=msg.get("b"); state["ask"]=msg.get("a")
                        state["last"]=msg.get("p") or ((state["bid"]+state["ask"])/2 if state["bid"] and state["ask"] else None)
                        state["spread"]=round(state["ask"]-state["bid"],3) if state["ask"] is not None and state["bid"] is not None else None
                        state["quote_time"]=msg.get("t")
                        state["quote_age"]=max(0,time.time()-msg["t"]/1000) if msg.get("t") else None
                        state["updated"]=utc_now()
                        await evaluate_tick(); await broadcast()
                    elif msg.get("f")=="error":
                        state["last_error"]=msg.get("message","WebSocket error")
        except Exception as e:
            state["status"]="RECONNECTING"; state["last_error"]=str(e); await broadcast()
            await asyncio.sleep(delay); delay=min(delay*2,60)

async def candle_loop():
    while True:
        try:
            await fetch_bars("1h"); await fetch_bars("15m"); await fetch_bars("5m")
            build_setup()
            await broadcast()
        except Exception as e:
            state["last_error"]=str(e); state["status"]="DATA ERROR" if state["status"]!="LIVE" else "LIVE — HISTORY ERROR"
            await broadcast()
        await asyncio.sleep(POLL)

@app.on_event("startup")
async def startup():
    app.state.tasks=[asyncio.create_task(websocket_feed()),asyncio.create_task(candle_loop())]

@app.on_event("shutdown")
async def shutdown():
    for task in getattr(app.state,"tasks",[]): task.cancel()

@app.get("/")
async def home(): return FileResponse(WEB/"index.html")

@app.get("/api/state")
async def api_state(): return state

@app.get("/health")
async def health(): return {"ok":True,"status":state["status"],"key_configured":bool(KEY)}

@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept(); clients.add(ws)
    await ws.send_text(json.dumps({"type":"state","data":state}))
    try:
        while True: await ws.receive_text()
    except WebSocketDisconnect: clients.discard(ws)
