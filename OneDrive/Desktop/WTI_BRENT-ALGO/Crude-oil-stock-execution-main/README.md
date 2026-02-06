# WTI-Brent Trading Agent (Dockerized)

Internal full-stack paired WTI/Brent execution system for OANDA. The stack runs a worker (strategy + order routing), a FastAPI API for UI/auth/state, a static web console, and Postgres for state and events.

## What's Included
- Worker loop that ingests prices, computes indicators, applies risk gates, and submits orders (or dry-run).
- FastAPI backend for UI auth, config/state/events/controls, positions, analytics, and candles.
- PostgreSQL for durable state snapshots, events, and controls.
- Web console (static HTML/CSS/JS) served by Nginx, proxying `/api`.
- Optional reverse-proxy Nginx with TLS termination.
- Structured JSON logging with redaction.

## License Agreement Alignment (OANDA)
The system is designed for internal use only and does not redistribute OANDA rates or licensed materials to third parties. Access to `/state` and `/events` should be restricted to your internal environment. Do not expose this service publicly without access controls.

Key guardrails applied:
- No retransmission or resale of OANDA Rates.
- Use limited to your internal operations.
- Maintain confidentiality of credentials and data.

Reference: `202406_API_License_Agreement.pdf`.

## Quick Start
1) Create `.env` and set:
   - `UI_LOGIN_PASSWORD` (required; cannot be empty or "changeme")
   - `DB_NAME`, `DB_USER`, `DB_PASSWORD`, `DB_PORT`
   - `DATABASE_URL` (SQLAlchemy URL, e.g. `postgresql+psycopg2://trading:trading@db:5432/trading`)
   - `API_PORT`, `WEB_PORT`
   - `OANDA_DEMO_*` and `OANDA_LIVE_*` for demo/live account credentials.
   - `DATA_MODE=auto|demo|live` to partition DB records (single worker runs one mode at a time).
   - `ENTRY_BLOCK_LOG_COOLDOWN_SECONDS` to throttle repeated ENTRY_BLOCKED logs (default 120s).
2) Optional mode flags:
   - `DRY_RUN=true` for pricing/account data without order submission.
3) Build and run:
   - `docker compose up --build`
4) Open the UI:
   - `http://localhost:WEB_PORT` (commonly 8080)

Logs are written to stdout and (when `LOG_FILE` is set by compose) to `./logs`.

## Resetting Data & Logs
If you need to point the stack at a different OANDA account or start from scratch:
1. Update the `.env` credentials (`OANDA_DEMO_*`, `OANDA_LIVE_*`, `UI_LOGIN_PASSWORD`, etc.) for the target account/mode.
2. Stop the stack and remove persisted volumes/archives:
   ```bash
   docker compose down --volumes
   rm -rf logs/*  # clears any captured JSON logs
   ```
3. Drop/recreate the Postgres schema (if you need more control):
   ```bash
   docker compose exec db dropdb --if-exists trading
   docker compose exec db createdb trading -O trading
   ```
4. Restart the stack with the fresh credentials:
   ```bash
   docker compose up --build
   ```
5. If you change `DATA_MODE`, restart the worker so it writes to the new partition and use `mode=demo|live` filters in the UI to view the correct dataset.

This ensures no residual engine-state/events remain from the previous account.

## Reverse Proxy + TLS (Nginx)
The reverse proxy expects:
- `PUBLIC_DOMAIN` in `.env`
- TLS files in `./certs/fullchain.pem` and `./certs/privkey.pem`
- ACME webroot at `./certbot`

Run:
- `docker compose --profile proxy up --build`
- Point DNS for `PUBLIC_DOMAIN` to this host

If you already have certs, place them in `certs/` before startup.

## Services
- API: `http://localhost:API_PORT`
- Web: `http://localhost:WEB_PORT`
- DB: `localhost:DB_PORT`
- Reverse proxy (optional): `https://PUBLIC_DOMAIN` -> web

## Stack
- Backend API: FastAPI (Python)
- Worker/Engine: Python service (paired trading engine + OANDA client)
- Database: PostgreSQL
- Web UI: Static HTML/CSS/JS served by Nginx
- Observability: Structured JSON logs to stdout
- Orchestration: Docker Compose (multi-container)

## Architecture Blueprint
```text
                                 Browser
                                    |
                                    | HTTPS (UI assets)
                                    v
                          +--------------------+
                          |   Web UI (Nginx)   |
                          |  static HTML/JS/CSS|
                          +---------+----------+
                                    |
                                    | HTTP JSON
                                    | /api/state /api/events /api/positions
                                    v
                          +---------+----------+
                          |   API (FastAPI)    |
                          | auth + DTOs + CORS |
                          +----+---------+-----+
                               |         |
                               | SQL     | REST
                               v         v
                      +--------+--+   +--+---------------------+
                      | Postgres |   |     OANDA API          |
                      | state    |   | pricing / accounts     |
                      | events   |   | orders / positions     |
                      +----+-----+
                           ^
                           | SQL + polling
                           |
                    +------+- - - - - - - - - - - - - - - - -+
                    |            Worker/Engine           |
                    | risk gates + grid logic + orders   |
                    +------------------------------------+
```

## Runtime Flow (Worker Loop)
1) Validate secrets (UI_LOGIN_PASSWORD).
2) Load settings from environment.
3) Restore counters and warm indicators from the last `WARM_START_TICKS`.
4) Reconcile open trades/positions (if live).
5) Each loop:
   - Poll controls and apply overrides.
   - Check market open via OANDA pricing status (fallback to tradeable instruments).
     - If both checks fail, keep the last known market state and mark status as unknown instead of forcing "closed".
   - Refresh OANDA candle indicators (when enabled).
   - Fetch price tick and account snapshot.
   - Apply trading guards (market open, controls, news blackout).
   - Run engine step: indicators, spread pause/resume, revaluation guard, volatility/correlation/exposure limits.
   - Convert entry/exit signals into orders, sync take-profit, and submit (or dry-run).
   - Persist state and recent events to Postgres.
   - Sleep `ENGINE_POLL_SECONDS`.

## Execution Modes
- Live data + live orders: `DRY_RUN=false`.
- Live data + no orders: `DRY_RUN=true` (pricing/account only, no order submission).
- UI can request `/positions?mode=demo|live` to view specific OANDA accounts (if configured).
- DB-backed endpoints accept `mode=demo|live` to read the corresponding partition; switching the worker requires restart.

## Market Open Detection
The worker determines market status using OANDA endpoints in this order:
1) Pricing status for the configured instruments (`/pricing`), using the `tradeable` or `status=tradeable` flags.
2) Tradeable instruments fallback (`/instruments`) if pricing status is missing.

If both checks fail (network/API errors), the worker keeps the **last known** market state and marks the status as **unknown** instead of forcing `closed`. The UI will display “Market status unknown” along with the error details in that case. Both pricing-status and tradeable checks are retried once before failing.

## Order Behavior
- Auto entries use LIMIT orders only, offset by `MIN_WTI_GAP` or `MIN_BRENT_GAP`.
- Ladder entries place one order above and one below the anchor price (nearest open order/position; falls back to current price), snapped to the gap grid.
- Ladder entries use STOP orders when the target price is on the far side of the current price (to avoid marketable LIMITs).
- Take-profit is attached to every entry order using `PROFIT_PER_BARREL`.
- Ladder placements are throttled to one order per 5 seconds (hardcoded).
- Exits use peak-reversal trailing logic: cancel take-profit and market close when price pulls back by `TRAILING_EXIT_GAP` and PnL ≥ `MIN_PROFIT_TOTAL`.
- Dry-run exits simulate a market fill immediately.
- If a trade is missing `trade_id`, the worker falls back to a MARKET reduce-only exit.
- Startup cooldown blocks new entries for `STARTUP_COOLDOWN_SECONDS`.
- Pending orders are shown in the UI; they do not block entries, but duplicate gap orders are skipped.
- When an entry is blocked because price is within the gap, the worker may place a resting limit order at the next gap level and replace it as the target drifts.

## Order Flow Example (WTI + Brent)
Assume:
- `MIN_WTI_GAP=0.50`, `MIN_BRENT_GAP=1.00`, `PROFIT_PER_BARREL=1.00`
- `MAX_LIMIT_ORDERS=7`, `MAX_TRADES_PER_DAY=8`
- WTI = 70.00, Brent = 80.00

Flow:
1) Entry signals fire:
   - WTI BUY LIMIT @ 69.50 (70.00 - 0.50) with TP @ 70.50
   - Brent SELL LIMIT @ 81.00 (80.00 + 1.00) with TP @ 80.00
2) Orders are pending until filled. No positions yet.
3) When a limit fills, the position opens and "orders today" increments.
4) If a trailing-exit triggers before TP fills:
   - Cancel TP for that trade.
   - Market-close the position immediately.
5) If 7 LIMIT orders are already pending, new entry orders are blocked.
6) `MAX_TRADES_PER_DAY` counts only filled entry orders (not pending).

## Risk Gates and Controls
- Spread pause/resume thresholds.
- Max trades per day/side (filled entry orders only) and min time between trades.
- Per-instrument grid level cap (`GRID_LEVELS_MAX`) and global max open positions (`MAX_OPEN_POSITIONS`); set to `0` to disable either cap.
- Exposure cap (`MAX_COMBINED_EXPOSURE_PCT`) uses margin-used ratio (`margin_used / equity`) when available, otherwise falls back to notional exposure.
- Volatility ratio (`VOL_ATR_MULTIPLIER`) and shock (`VOL_SHOCK_MULTIPLIER`).
- Correlation minimum (`CORRELATION_MIN`).
- Max pending limit orders (`MAX_LIMIT_ORDERS`).
- API rate-limit exposure is monitored: all HTTP calls re-use a `requests.Session` to avoid opening a new TLS connection per poll, rate-limit headers (`X-RateLimit-*`) are logged with `OANDA_RATE_LIMIT`, and `ACCOUNT_SUMMARY_POLL_SECONDS` caches `/summary` so repeated account snapshots can be skipped while the worker emits `ACCOUNT_SNAPSHOT_RATE_LIMIT`/`ACCOUNT_SNAPSHOT_RETRY` events when OANDA throttles a request.
- Revaluation guard: `(balance - marginCloseoutPositionValue)` per open unit blocks buy/sell/net entries.
- Manual controls: `trading_enabled`, `pause_entries`, and gap/limit overrides saved in DB.
- Control updates apply to new orders only; existing pending orders remain, and new limits are allowed up to the updated caps.
- News blackout uses NewsAPI headlines within `NEWS_BLACKOUT_MINUTES`.

## OANDA Rate Limit Safeguards
- The worker reuses a single `requests.Session` in `OandaClient` so it doesn’t open more than two new TLS connections per second and can read `X-RateLimit-*` headers (those values are logged under `OANDA_RATE_LIMIT`).
- Account summaries are cached for `ACCOUNT_SUMMARY_POLL_SECONDS` seconds, retries are attempted with exponential backoff, and `ACCOUNT_SNAPSHOT_RATE_LIMIT` / `ACCOUNT_SNAPSHOT_RETRY` events log the remaining/reset headers when OANDA throws a 429 or a timeout. If retries fail, the worker keeps using the last known snapshot instead of crashing.

## Indicators
- Source: `INDICATOR_SOURCE=OANDA_CANDLES` (default) or `ENGINE`.
- OANDA candles refresh every `INDICATOR_REFRESH_SECONDS` with `INDICATOR_GRANULARITY` and `INDICATOR_COUNT`.
- Correlation uses the last `INDICATOR_CORRELATION_LOOKBACK` candle returns when using OANDA.
- ATR ratio uses 14/30 ATR plus intraday range ratio; shock triggers at `VOL_SHOCK_MULTIPLIER`.
- If OANDA candles are unavailable, the worker falls back to tick-based indicators.

## UI Auth
- `/api/auth/login` returns an HMAC token.
- Token TTL: `UI_AUTH_TTL_SECONDS` (default 86400).
- Token secret: `UI_AUTH_SECRET` (defaults to `UI_LOGIN_PASSWORD`).
- UI stores the token in sessionStorage.

## API Endpoints (UI uses `/api/...`)
Public:
- `GET /health`
- `GET /status`
- `POST /auth/login`

Authenticated:
- `GET /config`
- `GET /state`
- `GET /events`
- `GET /executions`
- `GET /positions` (supports `mode=demo|live` for OANDA view)
- `GET /oanda/account` (supports `mode=demo|live`)
- `GET /analytics` (supports `mode=demo|live`)
- `GET /candles` (supports `mode=demo|live`)

## Demo vs Live (Simple Mode)
- One worker runs one mode at a time; choose via `DATA_MODE` and restart to switch.
- `DATA_MODE=auto` uses live only when `OANDA_LIVE_*` credentials are present, otherwise demo.
- The same database can store both demo/live records (partitioned by `mode`).
- The UI toggle selects which mode to view; it does not switch the worker.
- `GET /analytics`
- `GET /candles` (daily only; max 50)
- `GET /news`
- `GET /controls` / `POST /controls`
- `POST /events` / `POST /state` (ingest helpers)

## Key Environment Variables
Core:
- `DATABASE_URL`, `OANDA_BASE_URL`, `OANDA_ACCOUNT_ID`, `OANDA_API_TOKEN`
- `DRY_RUN`

Trading and risk:
- `DEFAULT_UNITS`, `MIN_WTI_GAP`, `MIN_BRENT_GAP`
- `GRID_LEVELS_MAX`, `MAX_OPEN_POSITIONS`, `MAX_TRADES_PER_DAY`, `MAX_TRADES_PER_SIDE`
- `MAX_LIMIT_ORDERS`
- `MIN_TIME_BETWEEN_TRADES_MIN`, `SPREAD_PAUSE_THRESHOLD`, `SPREAD_RESUME_LOW`, `SPREAD_RESUME_HIGH`
- `CORRELATION_MIN`, `PROFIT_PER_BARREL`, `MIN_PROFIT_TOTAL`, `MAX_COMBINED_EXPOSURE_PCT`
- `TRAILING_EXIT_GAP`
- `VOL_ATR_MULTIPLIER`, `VOL_SHOCK_MULTIPLIER`, `STARTUP_COOLDOWN_SECONDS`, `WARM_START_TICKS`
- `PAIR_LONG_INSTRUMENT`, `PAIR_SHORT_INSTRUMENT`

Indicators:
- `INDICATOR_SOURCE`, `INDICATOR_GRANULARITY`, `INDICATOR_COUNT`
- `INDICATOR_REFRESH_SECONDS`, `INDICATOR_CORRELATION_LOOKBACK`

Worker loop:
- `ENGINE_POLL_SECONDS`, `CONTROL_POLL_SECONDS`
- `ACCOUNT_SUMMARY_POLL_SECONDS` (seconds to cache `/summary` before fetching again)

News:
- `NEWS_API_KEY`, `NEWS_PROVIDER`, `NEWS_BLACKOUT_MINUTES`
- `NEWS_QUERY`, `NEWS_LOOKBACK_HOURS`, `NEWS_LOOKAHEAD_HOURS`
- `NEWS_LANGUAGE`, `NEWS_PAGE_SIZE`, `NEWS_CACHE_SECONDS`

UI auth:
- `UI_LOGIN_PASSWORD`, `UI_AUTH_SECRET`, `UI_AUTH_TTL_SECONDS`

Logging:
- `LOG_LEVEL`, `LOG_FILE`

Notes:
- `SESSION_*` and `VOL_LOOKBACK_DAYS` are reserved but not enforced in the current code.

## Logging
JSON logs are emitted to stdout for easy parsing, with redaction of common secret keys.

Examples:
- `SPREAD_PAUSE`, `SPREAD_RESUME`
- `ENTRY`, `EXIT`
- `VOL_SHOCK`, `CORRELATION_LOW`

## Testing
Run unit tests:
- `pytest`

## Pre-commit (Secrets Scan)
Pre-commit runs gitleaks before commits to catch secrets.

Setup:
- `python3.11 -m pip install -r requirements-dev.txt`
- `python3.11 -m pre_commit install`

Run manually:
- `python3.11 -m pre_commit run --all-files`

If `pre-commit` is installed but not on your PATH (pyenv), either:
- use the `python3.11 -m pre_commit ...` commands above, or
- run `pyenv rehash` and retry `pre-commit ...`.

## Notes and Limitations
 - News feed is headline-based (NewsAPI); it does not provide future events.
- Market-open gating uses OANDA pricing status/tradeable flags; session fallback times are not enforced.
- API CORS allowlist only includes `http://localhost:8080` (update if hosting elsewhere).
- UI candle panels use daily granularity; strategy indicators can use different granularity.
