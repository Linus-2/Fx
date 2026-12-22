# KING OF GOLD — XAU/USD Android-ready signal app

This is a deployable starter MVP: FastAPI backend + installable Android PWA.
It uses SiftingIO for XAUUSD quotes, historical candles and WebSocket ticks.
It does **not** place broker orders. Signals are alerts for manual execution.

## Important
- Rotate the API key previously pasted into chat. Put the replacement only in `backend/.env`.
- SiftingIO quotes are an aggregated reference feed; they may differ from your broker's executable XAU/USD bid/ask.
- Strategy rules are transparent technical filters, not guaranteed institutional order-flow detection or profitable predictions.
- Do not use live alerts for real-money trading until paper-tested and broker quote differences are measured.

## Run locally on Kali/Linux
1. Install Python 3.11+ and Node is not required.
2. `cd backend`
3. `python -m venv .venv && source .venv/bin/activate`
4. `pip install -r requirements.txt`
5. `cp .env.example .env` and edit `.env` with your rotated SiftingIO key.
6. `uvicorn app:app --host 0.0.0.0 --port 8000`

Open `http://localhost:8000`. For an Android phone on the same Wi-Fi, open
`http://YOUR_KALI_LAN_IP:8000`. For installable PWA and push notifications,
deploy behind HTTPS (for example a VPS with a domain and reverse proxy), then
open the HTTPS URL in Chrome on Android and choose Install app / Add to Home screen.

## Configuration
- `SIFTING_API_KEY`: required.
- `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`: optional Telegram alerts.
- `RISK_USD`: default 0.50 (1% of $50).
- `MIN_RR`: default 1.5.
- `MAX_QUOTE_AGE_SECONDS`: default 30.
- `POLL_CANDLES_SECONDS`: default 30.

## Data routes
- REST snapshot: `GET /v1/snapshot/commodities?symbols=XAUUSD`
- Historical bars: `GET /v1/hist/commodities/XAUUSD/bars?interval=1m|5m|15m|1h|4h`
- WebSocket: `wss://stream.sifting.io/ws/v1`, authenticate with JSON auth frame,
  then subscribe using `{"op":"subscribe","product":"com","symbols":["XAUUSD"]}`.
The backend uses the documented WebSocket protocol and REST paths. If your plan
does not include commodities streaming/history, the app reports the feed error.

## Strategy logic in this MVP
- H1 EMA20/EMA50 directional bias.
- M15 recent liquidity sweep followed by close beyond a recent swing (simple CHoCH proxy).
- M5 fair-value-gap candidate; entry is the FVG midpoint.
- SL is beyond the sweep extreme with a small ATR buffer; TP1/TP2 are 1.5R/2.5R.
- It waits for price to reach the entry, checks quote freshness and spread, and
  invalidates stale/structurally broken setups. It does not chase price.
This is an initial, auditable ruleset—not a validated ICT detector. Backtest and
paper-trade before relying on it.

## Production checklist
- Deploy backend with HTTPS/WSS and persistent process supervision.
- Set environment secrets on the server, not in Android assets.
- Configure Telegram bot/chat if desired.
- Add real Android push via a push provider if needed; this PWA includes in-app
  live updates and Telegram alerts. Browser push requires HTTPS and VAPID setup.
- Backtest across multiple market regimes; add spread/slippage and broker quote
  validation; review data licensing before public/commercial distribution.
