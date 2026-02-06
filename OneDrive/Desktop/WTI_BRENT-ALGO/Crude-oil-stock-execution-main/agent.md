# Trading Agent Guide

## Purpose
The agent executes paired WTI/Brent trades using a grid strategy with risk gates.

## Modes
- Live data + live orders: `DRY_RUN=false`.
- Live data + no orders: `DRY_RUN=true`.

## Control Flow
1) Worker loads recent ticks to warm indicators.
2) Market-open status is checked via OANDA pricing `status`/`tradeable` fields.
3) Indicators are computed from engine ticks or OANDA candles (`INDICATOR_SOURCE`).
4) Engine evaluates spread, volatility, correlation, trade limits, exposure, and controls.
5) Engine emits entry/exit signals; worker places LIMIT orders and syncs take-profit.
6) Positions open only on fills; filled entries increment order counters.
7) Engine state and events are persisted to Postgres.
8) API serves state, events, positions, analytics, and controls.

## UI Auth
- UI access uses `UI_LOGIN_PASSWORD` with tokens from `/api/auth/login`.

## Observability
- Logs are structured JSON with `event_code` and `metadata`.
- Recent events are persisted to `EventRecord` and shown in the UI.
- Recent auto entries/exits are stored as execution events and shown in the UI.
- UI times are displayed in Eastern Time.

## Current Limitations
- News blackout uses NewsAPI headlines only (no future event calendar).
- Session fallback times are not enforced; market-open uses OANDA pricing status.

## Order Behavior
- Auto entries use gap-based LIMIT orders only (offset by `MIN_WTI_GAP` / `MIN_BRENT_GAP`).
- Ladder entries place one order above and one below the anchor price (nearest open order/position; falls back to current price), snapped to the gap grid.
- Ladder entries use STOP orders when the target price is on the far side of the current price (to avoid marketable LIMITs).
- Ladder placements are throttled to one order per 5 seconds (hardcoded).
- MARKET orders are used only for exits.
- Take-profit is attached to every entry order.
- Exits use peak-reversal trailing logic: cancel take-profit and market close when price pulls back by `TRAILING_EXIT_GAP` and PnL ≥ `MIN_PROFIT_TOTAL`.
- If `trade_id` is missing, exits fall back to MARKET reduce-only orders.
- Startup cooldown blocks auto entries for `STARTUP_COOLDOWN_SECONDS`.
- Pending orders are displayed in UI but do not block entries.
- Pending LIMIT orders are capped by `MAX_LIMIT_ORDERS`.
- Control changes affect new orders only; existing pending orders are never canceled and additional limits are allowed up to the updated cap.
- Orders per day counts only filled entry orders.

## Rate-Limit Safeguards
- `ACCOUNT_SUMMARY_POLL_SECONDS` caches the `/summary` response so the worker doesn’t hit that endpoint on every tick.
- The OANDA client keeps a single `requests.Session` to avoid opening more than two new TLS connections per second and logs `X-RateLimit-*` headers for every call.
- Snapshot retries emit `ACCOUNT_SNAPSHOT_RATE_LIMIT`/`ACCOUNT_SNAPSHOT_RETRY` warnings and fall back to the last good snapshot if OANDA keeps timing out or returning 429.

## Risk Gates
- `GRID_LEVELS_MAX` and `MAX_OPEN_POSITIONS` can be disabled by setting them to `0`.
- Exposure cap uses margin-used ratio (`margin_used / equity`) when available, otherwise falls back to notional exposure.

## Indicator Settings
- `INDICATOR_SOURCE=OANDA_CANDLES` (default) or `ENGINE`.
- `INDICATOR_GRANULARITY`, `INDICATOR_COUNT`, `INDICATOR_REFRESH_SECONDS`.
- `INDICATOR_CORRELATION_LOOKBACK` controls correlation window.
