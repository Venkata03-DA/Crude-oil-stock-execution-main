from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import base64
import hashlib
import hmac
import json
import logging
import os
import requests
import time
from sqlalchemy import or_, text, cast, String, func
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.orm import Session

from app.core.db import SessionLocal, engine
from app.models.db import Base, ControlRecord, EngineStateRecord, EventRecord
from shared.trading import Settings, configure_logging, get_logger

module_logger = logging.getLogger(__name__)

app = FastAPI(title="WTI-Brent Trading API", version="0.1.0")

def _clean_env(name: str) -> str | None:
    raw = os.getenv(name)
    if raw is None:
        return None
    return raw.split("#", 1)[0].strip()




def _get_int_env(name: str, default: int) -> int:
    value = _clean_env(name)
    if value is None or value == "":
        return default
    try:
        return int(value)
    except ValueError:
        module_logger.warning("Invalid int for %s; using default.", name)
        return default


def _get_bool_env(name: str, default: bool) -> bool:
    value = _clean_env(name)
    if value is None or value == "":
        return default
    lowered = value.lower()
    if lowered in ("1", "true", "yes", "on"):
        return True
    if lowered in ("0", "false", "no", "off"):
        return False
    module_logger.warning("Invalid bool for %s; using default.", name)
    return default


def _ensure_mode_column() -> None:
    if engine.dialect.name == "sqlite":
        return
    statements = [
        "ALTER TABLE engine_state ADD COLUMN IF NOT EXISTS mode VARCHAR(16) NOT NULL DEFAULT 'demo'",
        "ALTER TABLE engine_events ADD COLUMN IF NOT EXISTS mode VARCHAR(16) NOT NULL DEFAULT 'demo'",
        "ALTER TABLE controls ADD COLUMN IF NOT EXISTS mode VARCHAR(16) NOT NULL DEFAULT 'demo'",
        "ALTER TABLE commands ADD COLUMN IF NOT EXISTS mode VARCHAR(16) NOT NULL DEFAULT 'demo'",
    ]
    try:
        with engine.begin() as conn:
            for statement in statements:
                conn.execute(text(statement))
    except Exception as exc:  # noqa: BLE001
        module_logger.warning("Mode column migration skipped: %s", exc)


Base.metadata.create_all(bind=engine)
_ensure_mode_column()


oanda_demo_base_url = _clean_env("OANDA_DEMO_BASE_URL") or "https://api-fxpractice.oanda.com"
oanda_demo_account_id = _clean_env("OANDA_DEMO_ACCOUNT_ID") or ""
oanda_demo_token = _clean_env("OANDA_DEMO_API_TOKEN") or ""
oanda_live_base_url = _clean_env("OANDA_LIVE_BASE_URL") or "https://api-fxtrade.oanda.com"
oanda_live_account_id = _clean_env("OANDA_LIVE_ACCOUNT_ID") or ""
oanda_live_token = _clean_env("OANDA_LIVE_API_TOKEN") or ""
ui_login_password = _clean_env("UI_LOGIN_PASSWORD") or ""
ui_auth_ttl_seconds = _get_int_env("UI_AUTH_TTL_SECONDS", 86400)
ui_auth_secret = _clean_env("UI_AUTH_SECRET") or ui_login_password
data_mode = (_clean_env("DATA_MODE") or "auto").lower()
if data_mode not in ("demo", "live", "auto"):
    module_logger.warning("Invalid DATA_MODE; defaulting to auto.")
    data_mode = "auto"


def _resolve_oanda_credentials(mode: str | None) -> tuple[str, str, str]:
    resolved = (mode or "demo").strip().lower()
    if resolved not in ("demo", "live"):
        raise HTTPException(status_code=400, detail="Invalid OANDA mode")
    if resolved == "live":
        return (oanda_live_base_url, oanda_live_account_id, oanda_live_token)
    return (oanda_demo_base_url, oanda_demo_account_id, oanda_demo_token)


def _resolve_data_mode(mode: str | None) -> str:
    resolved = (mode or data_mode).strip().lower()
    if resolved not in ("demo", "live", "auto"):
        raise HTTPException(status_code=400, detail="Invalid data mode")
    if resolved == "auto":
        return "live" if oanda_live_account_id and oanda_live_token else "demo"
    if resolved == "live" and (not oanda_live_account_id or not oanda_live_token):
        module_logger.warning("DATA_MODE=live but live credentials missing; falling back to demo.")
        return "demo"
    return resolved


def _resolve_default_oanda_credentials() -> tuple[str, str, str]:
    resolved = _resolve_data_mode(None)
    return _resolve_oanda_credentials(resolved)


def _parse_news_time(raw: str) -> datetime | None:
    if not raw:
        return None
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(raw)
    except ValueError:
        return None


def _parse_iso_ts(raw: str | None) -> datetime | None:
    if not raw:
        return None
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed


def _start_of_et_day(now: datetime | None = None) -> datetime:
    if now is None:
        now = datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    try:
        et = ZoneInfo("America/New_York")
    except ZoneInfoNotFoundError:
        et = timezone.utc
    local_now = now.astimezone(et)
    local_start = local_now.replace(hour=0, minute=0, second=0, microsecond=0)
    return local_start.astimezone(timezone.utc)




def _news_config() -> dict:
    return {
        "provider": (_clean_env("NEWS_PROVIDER") or "newsapi").lower(),
        "api_key": _clean_env("NEWS_API_KEY") or "",
        "query": _clean_env("NEWS_QUERY")
        or "crude OR oil OR opec OR gulf oil OR brent OR brant OR wti",
        "lookback_hours": _get_int_env("NEWS_LOOKBACK_HOURS", 12),
        "lookahead_hours": _get_int_env("NEWS_LOOKAHEAD_HOURS", 24),
        "language": _clean_env("NEWS_LANGUAGE") or "en",
        "page_size": _get_int_env("NEWS_PAGE_SIZE", 20),
        "cache_seconds": _get_int_env("NEWS_CACHE_SECONDS", 300),
    }


_NEWS_CACHE: dict = {}
_NEWS_CACHE_TS = 0.0
_NEWS_LAST_OK: dict = {}
_NEWS_LAST_OK_TS = 0.0
_NEWS_BACKOFF_UNTIL = 0.0
_NEWS_LAST_ERROR_TS = 0.0


def _fetch_newsapi(config: dict) -> dict:
    now = datetime.now(timezone.utc)
    from_ts = now - timedelta(hours=config["lookback_hours"])
    params = {
        "q": config["query"],
        "from": from_ts.isoformat(timespec="seconds"),
        "sortBy": "publishedAt",
        "language": config["language"],
        "pageSize": config["page_size"],
        "searchIn": "title,description",
    }
    headers = {"X-Api-Key": config["api_key"]}
    try:
        response = requests.get(
            "https://newsapi.org/v2/everything",
            params=params,
            headers=headers,
            timeout=10,
        )
        response.raise_for_status()
        payload = response.json()
    except Exception as exc:  # noqa: BLE001
        status_code = None
        retry_after = None
        if isinstance(exc, requests.HTTPError) and exc.response is not None:
            status_code = exc.response.status_code
            retry_after = exc.response.headers.get("Retry-After")
        error_meta = {"error": str(exc)}
        if status_code:
            error_meta["status"] = status_code
        if retry_after:
            error_meta["retry_after"] = retry_after
        logger.error(
            "News API request failed.",
            extra={"event_code": "NEWS_FETCH_FAILED", "metadata": error_meta},
        )
        retry_after_seconds = None
        if retry_after:
            try:
                retry_after_seconds = int(retry_after)
            except ValueError:
                retry_after_seconds = None
        return {
            "status": "error",
            "provider": config["provider"],
            "events": [],
            "message": "News feed request failed.",
            "window_hours_past": config["lookback_hours"],
            "window_hours_future": config["lookahead_hours"],
            "rate_limited": status_code == 429,
            "retry_after_seconds": retry_after_seconds,
        }

    if payload.get("status") != "ok":
        message = payload.get("message") or "News provider error."
        logger.error(
            "News API returned error.",
            extra={"event_code": "NEWS_FETCH_FAILED", "metadata": {"error": message}},
        )
        return {
            "status": "error",
            "provider": config["provider"],
            "events": [],
            "message": message,
            "window_hours_past": config["lookback_hours"],
            "window_hours_future": config["lookahead_hours"],
            "rate_limited": False,
            "retry_after_seconds": None,
        }

    events = []
    for article in payload.get("articles", []):
        published_at = article.get("publishedAt")
        parsed_time = _parse_news_time(published_at)
        if parsed_time is None:
            continue
        events.append(
            {
                "time": parsed_time.isoformat(),
                "title": article.get("title") or "Untitled",
                "source": (article.get("source") or {}).get("name"),
                "url": article.get("url"),
            }
        )
    return {
        "status": "enabled",
        "provider": config["provider"],
        "events": events,
        "message": f"Showing recent headlines from the last {config['lookback_hours']} hours.",
        "window_hours_past": config["lookback_hours"],
        "window_hours_future": config["lookahead_hours"],
        "last_updated": now.isoformat(),
    }

configure_logging()
logger = get_logger("api")


def _enforce_default_secrets() -> None:
    defaults = []
    if not ui_login_password.strip():
        defaults.append("UI_LOGIN_PASSWORD (empty)")
    if ui_login_password.strip().lower() == "changeme":
        defaults.append("UI_LOGIN_PASSWORD")
    if defaults:
        logger.error(
            "Default secrets detected; refusing to start.",
            extra={"event_code": "DEFAULT_SECRETS", "metadata": {"vars": defaults}},
        )
        raise RuntimeError("Default or missing secrets configured; update environment variables.")


_enforce_default_secrets()

allowed_origins = [
    "http://localhost:8080",
    "http://127.0.0.1:8080",
]
app.add_middleware(
    CORSMiddleware,
    allow_origins=allowed_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(raw: str) -> bytes:
    padding = "=" * (-len(raw) % 4)
    return base64.urlsafe_b64decode(raw + padding)


def _issue_ui_token() -> dict:
    now = int(time.time())
    payload = {"iat": now, "exp": now + ui_auth_ttl_seconds}
    payload_json = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    signature = hmac.new(ui_auth_secret.encode("utf-8"), payload_json, hashlib.sha256).digest()
    token = f"{_b64url_encode(payload_json)}.{_b64url_encode(signature)}"
    return {"token": token, "expires_at": payload["exp"]}


def _verify_ui_token(token: str) -> bool:
    if not ui_auth_secret:
        return False
    if "." not in token:
        return False
    payload_b64, sig_b64 = token.split(".", 1)
    try:
        payload_json = _b64url_decode(payload_b64)
        signature = _b64url_decode(sig_b64)
        expected = hmac.new(ui_auth_secret.encode("utf-8"), payload_json, hashlib.sha256).digest()
        if not hmac.compare_digest(signature, expected):
            return False
        payload = json.loads(payload_json.decode("utf-8"))
    except Exception:  # noqa: BLE001
        return False
    if int(payload.get("exp", 0)) < int(time.time()):
        return False
    return True


def _require_ui_auth(
    authorization: str | None = Header(default=None),
    x_ui_auth: str | None = Header(default=None),
) -> None:
    if not ui_login_password:
        return
    token = ""
    if authorization and authorization.lower().startswith("bearer "):
        token = authorization.split(" ", 1)[1].strip()
    elif x_ui_auth:
        token = x_ui_auth.strip()
    if not token or not _verify_ui_token(token):
        raise HTTPException(status_code=401, detail="Unauthorized")


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/status")
def status(mode: str | None = None, db: Session = Depends(get_db)) -> dict:
    resolved_mode = _resolve_data_mode(mode)
    api_status = "ok"
    db_ok = True
    db_error = ""
    try:
        db.execute(text("SELECT 1"))
    except Exception as exc:  # noqa: BLE001
        db_ok = False
        db_error = str(exc)
    record = (
        db.query(EngineStateRecord)
        .filter(or_(EngineStateRecord.mode == resolved_mode, EngineStateRecord.mode.is_(None)))
        .order_by(EngineStateRecord.id.desc())
        .first()
    )
    now = datetime.utcnow()
    worker_ok = False
    stale_seconds = None
    last_state_at = None
    stale_threshold = 30
    market_open = None
    if record and record.timestamp:
        last_ts = record.timestamp
        if last_ts.tzinfo is not None:
            last_ts = last_ts.replace(tzinfo=None)
        last_state_at = record.timestamp.isoformat()
        delta = now - last_ts
        stale_seconds = int(delta.total_seconds())
        payload = record.payload or {}
        market_open = payload.get("market_open")
        settings = Settings()
        if market_open is False:
            stale_threshold = max(30, settings.off_market_poll_seconds + 30)
        worker_ok = stale_seconds < stale_threshold
    return {
        "api": api_status,
        "db": {"ok": db_ok, "error": db_error or None},
        "worker": {
            "ok": worker_ok,
            "last_state_at": last_state_at,
            "stale_seconds": stale_seconds,
            "stale_threshold": stale_threshold,
            "market_open": market_open,
        },
        "ui": "ok",
        "mode": resolved_mode,
    }


@app.get("/config")
def config(_: None = Depends(_require_ui_auth)) -> dict:
    settings = Settings()
    return settings.as_public()


@app.post("/auth/login")
def login(payload: dict) -> dict:
    if not ui_login_password:
        raise HTTPException(status_code=400, detail="Login not configured")
    password = payload.get("password", "")
    if not hmac.compare_digest(password, ui_login_password):
        raise HTTPException(status_code=401, detail="Invalid credentials")
    return _issue_ui_token()


@app.get("/analytics")
def analytics(
    limit: int = 120,
    mode: str | None = None,
    db: Session = Depends(get_db),
    _: None = Depends(_require_ui_auth),
) -> dict:
    resolved_mode = _resolve_data_mode(mode)
    rows = (
        db.query(EngineStateRecord)
        .filter(or_(EngineStateRecord.mode == resolved_mode, EngineStateRecord.mode.is_(None)))
        .order_by(EngineStateRecord.id.desc())
        .limit(min(limit, 500))
        .all()
    )
    series = []
    for row in reversed(rows):
        payload = row.payload or {}
        last_tick = payload.get("last_tick") or {}
        if not last_tick:
            continue
        series.append(
            {
                "timestamp": last_tick.get("timestamp"),
                "wti": last_tick.get("wti"),
                "brent": last_tick.get("brent"),
                "spread": last_tick.get("spread"),
            }
        )
    return {"points": series}


@app.get("/candles")
def candles(
    instrument: str,
    granularity: str = "D",
    count: int = 10,
    mode: str | None = None,
    _: None = Depends(_require_ui_auth),
) -> dict:
    settings = Settings()
    allowed = {settings.instrument_wti, settings.instrument_brent}
    if instrument not in allowed:
        raise HTTPException(status_code=400, detail="Instrument not allowed")
    if granularity != "D":
        raise HTTPException(status_code=400, detail="Granularity not allowed")
    count = max(1, min(int(count), 50))
    base_url, account_id, token = _resolve_oanda_credentials(_resolve_data_mode(mode))
    if not token:
        return {"instrument": instrument, "granularity": granularity, "candles": []}
    url = f"{base_url}/v3/instruments/{instrument}/candles"
    params = {"granularity": granularity, "count": count, "price": "M"}
    headers = {"Authorization": f"Bearer {token}"}
    response = requests.get(url, headers=headers, params=params, timeout=10)
    response.raise_for_status()
    data = response.json()
    candles = []
    for item in data.get("candles", []):
        mid = item.get("mid", {})
        if not mid:
            continue
        candles.append(
            {
                "time": item.get("time"),
                "open": float(mid.get("o", 0.0)),
                "high": float(mid.get("h", 0.0)),
                "low": float(mid.get("l", 0.0)),
                "close": float(mid.get("c", 0.0)),
            }
        )
    return {"instrument": instrument, "granularity": granularity, "candles": candles}


@app.get("/news")
def news_status(_: None = Depends(_require_ui_auth)) -> dict:
    global _NEWS_CACHE, _NEWS_CACHE_TS, _NEWS_LAST_OK, _NEWS_LAST_OK_TS, _NEWS_BACKOFF_UNTIL, _NEWS_LAST_ERROR_TS  # noqa: PLW0603
    config = _news_config()
    if not config["api_key"]:
        return {
            "status": "disabled",
            "provider": config["provider"],
            "events": [],
            "message": "News provider not configured.",
            "window_hours_past": config["lookback_hours"],
            "window_hours_future": config["lookahead_hours"],
        }
    if config["provider"] != "newsapi":
        return {
            "status": "disabled",
            "provider": config["provider"],
            "events": [],
            "message": "Unsupported provider; set NEWS_PROVIDER=newsapi.",
            "window_hours_past": config["lookback_hours"],
            "window_hours_future": config["lookahead_hours"],
        }
    now = time.time()
    if _NEWS_BACKOFF_UNTIL and now < _NEWS_BACKOFF_UNTIL:
        if _NEWS_LAST_OK:
            payload = dict(_NEWS_LAST_OK)
            payload["warning"] = "rate_limited"
            payload["next_retry_at"] = datetime.fromtimestamp(_NEWS_BACKOFF_UNTIL, tz=timezone.utc).isoformat()
            payload["cached_at"] = datetime.fromtimestamp(_NEWS_LAST_OK_TS, tz=timezone.utc).isoformat()
            return payload
        return {
            "status": "error",
            "provider": config["provider"],
            "events": [],
            "message": "News provider rate limited.",
            "window_hours_past": config["lookback_hours"],
            "window_hours_future": config["lookahead_hours"],
            "warning": "rate_limited",
            "next_retry_at": datetime.fromtimestamp(_NEWS_BACKOFF_UNTIL, tz=timezone.utc).isoformat(),
        }
    if _NEWS_CACHE and now - _NEWS_CACHE_TS < config["cache_seconds"]:
        return _NEWS_CACHE
    payload = _fetch_newsapi(config)
    if payload.get("status") == "ok":
        _NEWS_CACHE = payload
        _NEWS_CACHE_TS = now
        _NEWS_LAST_OK = payload
        _NEWS_LAST_OK_TS = now
        return payload

    if payload.get("rate_limited"):
        retry_after = payload.get("retry_after_seconds")
        backoff_seconds = retry_after if retry_after is not None else max(config["cache_seconds"], 900)
        _NEWS_BACKOFF_UNTIL = now + backoff_seconds
        if _NEWS_LAST_OK:
            cached = dict(_NEWS_LAST_OK)
            cached["warning"] = "rate_limited"
            cached["next_retry_at"] = datetime.fromtimestamp(_NEWS_BACKOFF_UNTIL, tz=timezone.utc).isoformat()
            cached["cached_at"] = datetime.fromtimestamp(_NEWS_LAST_OK_TS, tz=timezone.utc).isoformat()
            return cached
    if now - _NEWS_LAST_ERROR_TS > 60:
        _NEWS_LAST_ERROR_TS = now
        logger.warning(
            "News feed error; returning fallback.",
            extra={"event_code": "NEWS_FETCH_FAILED", "metadata": {"error": payload.get("message")}},
        )
    _NEWS_CACHE = payload
    _NEWS_CACHE_TS = now
    return payload


@app.get("/state")
def state(mode: str | None = None, db: Session = Depends(get_db), _: None = Depends(_require_ui_auth)) -> dict:
    resolved_mode = _resolve_data_mode(mode)
    record = (
        db.query(EngineStateRecord)
        .filter(or_(EngineStateRecord.mode == resolved_mode, EngineStateRecord.mode.is_(None)))
        .order_by(EngineStateRecord.id.desc())
        .first()
    )
    if not record:
        return {"status": "empty", "mode": resolved_mode}
    return {
        "timestamp": record.timestamp.isoformat(),
        "status": record.status,
        "payload": record.payload,
        "mode": resolved_mode,
    }


@app.get("/controls")
def get_controls(mode: str | None = None, db: Session = Depends(get_db), _: None = Depends(_require_ui_auth)) -> dict:
    resolved_mode = _resolve_data_mode(mode)
    record = (
        db.query(ControlRecord)
        .filter(or_(ControlRecord.mode == resolved_mode, ControlRecord.mode.is_(None)))
        .order_by(ControlRecord.id.desc())
        .first()
    )
    return {"controls": record.payload if record else {}, "mode": resolved_mode}


@app.post("/controls")
def set_controls(
    payload: dict,
    mode: str | None = None,
    db: Session = Depends(get_db),
    _: None = Depends(_require_ui_auth),
) -> dict:
    resolved_mode = _resolve_data_mode(mode)
    record = ControlRecord(created_at=datetime.utcnow(), payload=payload or {}, mode=resolved_mode)
    db.add(record)
    db.commit()
    return {"status": "ok", "controls": record.payload, "mode": resolved_mode}


@app.get("/events")
def events(
    limit: int = 50,
    offset: int = 0,
    q: str | None = None,
    event_type: str | None = None,
    instrument: str | None = None,
    from_ts: str | None = None,
    to_ts: str | None = None,
    mode: str | None = None,
    db: Session = Depends(get_db),
    _: None = Depends(_require_ui_auth),
) -> dict:
    resolved_mode = _resolve_data_mode(mode)
    query = db.query(EventRecord).filter(
        or_(EventRecord.mode == resolved_mode, EventRecord.mode.is_(None))
    )
    if event_type:
        query = query.filter(EventRecord.event_type == event_type)
    if q:
        like = f"%{q}%"
        query = query.filter(
            or_(
                EventRecord.message.ilike(like),
                cast(EventRecord.metadata_json, String).ilike(like),
                EventRecord.event_type.ilike(like),
            )
        )
    if instrument:
        like = f"%{instrument}%"
        query = query.filter(cast(EventRecord.metadata_json, String).ilike(like))
    if from_ts:
        try:
            from_dt = datetime.fromisoformat(from_ts)
            query = query.filter(EventRecord.timestamp >= from_dt)
        except ValueError:
            pass
    if to_ts:
        try:
            to_dt = datetime.fromisoformat(to_ts)
            query = query.filter(EventRecord.timestamp <= to_dt)
        except ValueError:
            pass
    rows = (
        query.order_by(EventRecord.id.desc())
        .offset(max(offset, 0))
        .limit(min(limit, 200))
        .all()
    )
    return {
        "events": [
            {
                "timestamp": row.timestamp.isoformat(),
                "event_type": row.event_type,
                "message": row.message,
                "metadata": row.metadata_json,
            }
            for row in rows
        ],
        "limit": min(limit, 200),
        "offset": max(offset, 0),
    }


@app.get("/executions")
def executions(
    limit: int = 20,
    mode: str | None = None,
    db: Session = Depends(get_db),
    _: None = Depends(_require_ui_auth),
) -> dict:
    resolved_mode = _resolve_data_mode(mode)
    rows = (
        db.query(EventRecord)
        .filter(EventRecord.event_type.in_(["AUTO_ENTRY_SENT", "AUTO_EXIT_SENT", "OANDA_ORDER_FILL"]))
        .filter(or_(EventRecord.mode == resolved_mode, EventRecord.mode.is_(None)))
        .order_by(EventRecord.id.desc())
        .limit(min(limit * 3, 200))
        .all()
    )
    filtered = []
    for row in rows:
        metadata = row.metadata_json or {}
        price = metadata.get("fill_price") or metadata.get("order_price") or metadata.get("price")
        if price is None:
            continue
        filtered.append(row)
        if len(filtered) >= min(limit, 100):
            break
    return {
        "events": [
            {
                "timestamp": row.timestamp.isoformat(),
                "event_type": row.event_type,
                "message": row.message,
                "metadata": row.metadata_json,
            }
            for row in filtered
        ]
    }


@app.get("/executions/closed")
def closed_executions(
    limit: int = 50,
    mode: str | None = None,
    from_ts: str | None = None,
    to_ts: str | None = None,
    db: Session = Depends(get_db),
    _: None = Depends(_require_ui_auth),
) -> dict:
    resolved_mode = _resolve_data_mode(mode)
    start_of_day = _start_of_et_day()
    from_dt = _parse_iso_ts(from_ts)
    to_dt = _parse_iso_ts(to_ts)
    if from_dt and to_dt and to_dt < from_dt:
        from_dt, to_dt = to_dt, from_dt
    query = (
        db.query(EventRecord)
        .filter(EventRecord.event_type.in_(["AUTO_EXIT_SENT", "OANDA_TRADE_CLOSE"]))
        .filter(EventRecord.timestamp >= (from_dt or start_of_day))
        .filter(or_(EventRecord.mode == resolved_mode, EventRecord.mode.is_(None)))
    )
    if to_dt:
        query = query.filter(EventRecord.timestamp <= to_dt)
    rows = (
        query.order_by(EventRecord.id.desc())
        .limit(min(limit, 200))
        .all()
    )
    return {
        "events": [
            {
                "timestamp": row.timestamp.isoformat(),
                "event_type": row.event_type,
                "message": row.message,
                "metadata": row.metadata_json,
            }
            for row in rows
        ]
    }


@app.get("/monitor/oanda")
def monitor_oanda(
    mode: str | None = None,
    db: Session = Depends(get_db),
    _: None = Depends(_require_ui_auth),
) -> dict:
    resolved_mode = _resolve_data_mode(mode)
    now = datetime.utcnow()
    intervals = {
        "last_5m": timedelta(minutes=5),
        "last_10m": timedelta(minutes=10),
        "last_30m": timedelta(minutes=30),
        "last_60m": timedelta(minutes=60),
    }
    counts: dict[str, int] = {}
    for label, delta in intervals.items():
        since = now - delta
        count = (
            db.query(func.count(EventRecord.id))
            .filter(EventRecord.event_type == "OANDA_API_CALL")
            .filter(EventRecord.timestamp >= since)
            .filter(or_(EventRecord.mode == resolved_mode, EventRecord.mode.is_(None)))
            .scalar()
        )
        counts[label] = count or 0
    latest = (
        db.query(EventRecord)
        .filter(EventRecord.event_type == "OANDA_API_CALL")
        .filter(or_(EventRecord.mode == resolved_mode, EventRecord.mode.is_(None)))
        .order_by(EventRecord.timestamp.desc())
        .first()
    )
    latest_meta = latest.metadata_json if latest else {}
    poll_error = (
        db.query(EventRecord)
        .filter(EventRecord.event_type == "OANDA_POLL_FAILED")
        .filter(or_(EventRecord.mode == resolved_mode, EventRecord.mode.is_(None)))
        .order_by(EventRecord.timestamp.desc())
        .first()
    )
    start_event = (
        db.query(EventRecord)
        .filter(EventRecord.event_type == "WORKER_START")
        .filter(or_(EventRecord.mode == resolved_mode, EventRecord.mode.is_(None)))
        .order_by(EventRecord.timestamp.desc())
        .first()
    )
    start_time = start_event.timestamp if start_event else None
    start_meta = start_event.metadata_json if start_event else {}
    since_start = 0
    if start_time:
        count_since_start = (
            db.query(func.count(EventRecord.id))
            .filter(EventRecord.event_type == "OANDA_API_CALL")
            .filter(EventRecord.timestamp >= start_time)
            .filter(or_(EventRecord.mode == resolved_mode, EventRecord.mode.is_(None)))
            .scalar()
        )
        since_start = count_since_start or 0
    return {
        "counts": counts,
        "last_seen": latest.timestamp.isoformat() if latest else None,
        "last_metadata": latest_meta,
        "poll_error": {
            "timestamp": poll_error.timestamp.isoformat(),
            "message": poll_error.message,
            "metadata": poll_error.metadata_json,
        }
        if poll_error
        else None,
        "start_time": start_time.isoformat() if start_time else None,
        "start_metadata": start_meta,
        "since_start": since_start,
    }


@app.post("/events")
def ingest_event(
    payload: dict,
    mode: str | None = None,
    db: Session = Depends(get_db),
    _: None = Depends(_require_ui_auth),
) -> dict:
    resolved_mode = _resolve_data_mode(mode)
    record = EventRecord(
        timestamp=datetime.utcnow(),
        event_type=payload.get("event_type", "UNKNOWN"),
        message=payload.get("message", ""),
        metadata_json=payload.get("metadata", {}),
        mode=resolved_mode,
    )
    db.add(record)
    db.commit()
    return {"status": "ok", "mode": resolved_mode}


@app.get("/positions")
def positions(mode: str | None = None, db: Session = Depends(get_db), _: None = Depends(_require_ui_auth)) -> dict:
    if mode:
        base_url, account_id, token = _resolve_oanda_credentials(mode)
        if not account_id or not token:
            return {
                "positions": [],
                "status": "disabled",
                "mode": mode,
                "message": "OANDA credentials missing for selected mode.",
            }
    if mode:
        base_url, account_id, token = _resolve_oanda_credentials(mode)
    else:
        base_url, account_id, token = _resolve_default_oanda_credentials()
    if not account_id or not token:
        return {"positions": [], "status": "disabled", "mode": mode or _resolve_data_mode(None)}
    url = f"{base_url}/v3/accounts/{account_id}/positions"
    headers = {"Authorization": f"Bearer {token}"}
    response = requests.get(url, headers=headers, timeout=10)
    response.raise_for_status()
    data = response.json()
    results = []
    for item in data.get("positions", []):
        instrument = item.get("instrument")
        long_units = float(item.get("long", {}).get("units", "0"))
        short_units = float(item.get("short", {}).get("units", "0"))
        if long_units != 0:
            results.append(
                {
                    "instrument": instrument,
                    "side": "BUY",
                    "units": int(abs(long_units)),
                    "entry_price": item.get("long", {}).get("averagePrice"),
                }
            )
        if short_units != 0:
            results.append(
                {
                    "instrument": instrument,
                    "side": "SELL",
                    "units": int(abs(short_units)),
                    "entry_price": item.get("short", {}).get("averagePrice"),
                }
            )
    payload = {"positions": results}
    if mode:
        payload.update({"status": "ok", "mode": mode, "source": "oanda"})
    return payload


@app.get("/trades")
def trades(mode: str | None = None, db: Session = Depends(get_db), _: None = Depends(_require_ui_auth)) -> dict:
    if mode:
        base_url, account_id, token = _resolve_oanda_credentials(mode)
        if not account_id or not token:
            return {
                "trades": [],
                "status": "disabled",
                "mode": mode,
                "message": "OANDA credentials missing for selected mode.",
            }
    if mode:
        base_url, account_id, token = _resolve_oanda_credentials(mode)
    else:
        base_url, account_id, token = _resolve_default_oanda_credentials()
    if not account_id or not token:
        return {"trades": [], "status": "disabled", "mode": mode or _resolve_data_mode(None)}
    url = f"{base_url}/v3/accounts/{account_id}/trades"
    headers = {"Authorization": f"Bearer {token}"}
    response = requests.get(url, headers=headers, params={"state": "OPEN"}, timeout=10)
    response.raise_for_status()
    data = response.json()
    results = []
    for item in data.get("trades", []):
        units_raw = item.get("currentUnits")
        try:
            units_val = float(units_raw)
        except (TypeError, ValueError):
            continue
        if units_val == 0:
            continue
        take_profit = item.get("takeProfitOrder") or {}
        stop_loss = item.get("stopLossOrder") or {}
        results.append(
            {
                "ticket": item.get("id"),
                "instrument": item.get("instrument"),
                "side": "BUY" if units_val > 0 else "SELL",
                "units": int(abs(units_val)),
                "entry_price": item.get("price"),
                "pnl": item.get("unrealizedPL"),
                "state": item.get("state"),
                "time_in_force": item.get("timeInForce"),
                "opened_at": item.get("openTime"),
                "take_profit_order_id": take_profit.get("id"),
                "take_profit_price": take_profit.get("price"),
                "stop_loss_order_id": stop_loss.get("id"),
                "stop_loss_price": stop_loss.get("price"),
            }
        )
    payload = {"trades": results}
    if mode:
        payload.update({"status": "ok", "mode": mode, "source": "oanda"})
    return payload


@app.get("/oanda/account")
def oanda_account(mode: str = "demo", _: None = Depends(_require_ui_auth)) -> dict:
    base_url, account_id, token = _resolve_oanda_credentials(mode)
    if not account_id or not token:
        return {
            "status": "disabled",
            "mode": mode,
            "message": "OANDA credentials missing for selected mode.",
        }
    url = f"{base_url}/v3/accounts/{account_id}/summary"
    headers = {"Authorization": f"Bearer {token}"}
    response = requests.get(url, headers=headers, timeout=10)
    response.raise_for_status()
    data = response.json()
    summary = data.get("account", {})
    return {
        "status": "ok",
        "mode": mode,
        "account": {
            "balance": summary.get("balance"),
            "nav": summary.get("NAV"),
            "margin_used": summary.get("marginUsed"),
            "margin_closeout_position_value": summary.get("marginCloseoutPositionValue"),
        },
    }


@app.post("/state")
def ingest_state(
    payload: dict,
    mode: str | None = None,
    db: Session = Depends(get_db),
    _: None = Depends(_require_ui_auth),
) -> dict:
    resolved_mode = _resolve_data_mode(mode)
    record = EngineStateRecord(
        timestamp=datetime.utcnow(),
        status=payload.get("status", "UNKNOWN"),
        payload=payload,
        mode=resolved_mode,
    )
    db.add(record)
    db.commit()
    return {"status": "ok", "mode": resolved_mode}
