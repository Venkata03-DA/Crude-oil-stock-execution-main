import os
import signal
import time
from datetime import datetime, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from decimal import Decimal, ROUND_HALF_UP, InvalidOperation

from sqlalchemy import or_, text, cast, String
import requests

from shared.trading import Settings, TradeEngine, configure_logging, get_logger
from shared.trading.indicators import ATR
from shared.trading.models import EntrySignal, ExitSignal, Position, PriceTick

from app.db import SessionLocal, engine
from app.models import Base, ControlRecord, EngineStateRecord, EventRecord
from app.monitoring import record_oanda_api_call
from app.services.account_service import OandaAccountService
from app.services.news_service import NewsService
from app.services.price_feed import OandaPriceFeed
from app.services.oanda_client import OandaClient
from app.settings import settings

configure_logging()
logger = get_logger("worker")

def _clean_env(name: str) -> str | None:
    raw = os.getenv(name)
    if raw is None:
        return None
    return raw.split("#", 1)[0].strip()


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
        logger.warning("Mode column migration skipped: %s", exc)


def _mode_filter(column, mode: str):  # noqa: ANN001
    return or_(column == mode, column.is_(None))


def _record_worker_start_event(metadata: dict | None = None) -> None:
    session = SessionLocal()
    try:
        session.add(
            EventRecord(
                timestamp=datetime.utcnow(),
                event_type="WORKER_START",
                message="Worker started.",
                metadata_json=metadata,
                mode=settings.data_mode,
            )
        )
        session.commit()
    except Exception as exc:  # noqa: BLE001
        logger.warning("Failed to record worker start event: %s", exc)
    finally:
        session.close()


Base.metadata.create_all(bind=engine)
_ensure_mode_column()


def _enforce_default_secrets() -> None:
    defaults = []
    if not (_clean_env("UI_LOGIN_PASSWORD") or ""):
        defaults.append("UI_LOGIN_PASSWORD (empty)")
    if (_clean_env("UI_LOGIN_PASSWORD") or "").lower() == "changeme":
        defaults.append("UI_LOGIN_PASSWORD")
    if defaults:
        logger.error(
            "Default secrets detected; refusing to start.",
            extra={"event_code": "DEFAULT_SECRETS", "metadata": {"vars": defaults}},
        )
        raise SystemExit("Default secrets configured; update environment variables.")


def _load_recent_ticks(session, limit: int) -> list[PriceTick]:
    mode = settings.data_mode
    rows = (
        session.query(EngineStateRecord)
        .filter(_mode_filter(EngineStateRecord.mode, mode))
        .order_by(EngineStateRecord.id.desc())
        .limit(limit)
        .all()
    )
    ticks: list[PriceTick] = []
    for row in reversed(rows):
        payload = row.payload or {}
        last_tick = payload.get("last_tick") or {}
        ts = last_tick.get("timestamp")
        if not ts:
            continue
        try:
            dt = datetime.fromisoformat(ts)
        except ValueError:
            continue
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        try:
            wti = float(last_tick.get("wti"))
            brent = float(last_tick.get("brent"))
        except (TypeError, ValueError):
            continue
        ticks.append(PriceTick(timestamp=dt, wti=wti, brent=brent))
    return ticks


def _restore_engine_state(engine_state: TradeEngine, session) -> None:
    mode = settings.data_mode
    record = (
        session.query(EngineStateRecord)
        .filter(_mode_filter(EngineStateRecord.mode, mode))
        .order_by(EngineStateRecord.id.desc())
        .first()
    )
    if not record:
        return
    payload = record.payload or {}
    engine_state.trades_today = int(payload.get("trades_today") or 0)
    engine_state.buy_trades_today = int(payload.get("buy_trades_today") or 0)
    engine_state.sell_trades_today = int(payload.get("sell_trades_today") or 0)
    last_tx = payload.get("last_oanda_tx_id")
    if last_tx is not None:
        try:
            engine_state.last_oanda_tx_id = int(last_tx)
        except (TypeError, ValueError):
            engine_state.last_oanda_tx_id = None
    ts = (payload.get("last_tick") or {}).get("timestamp") or payload.get("timestamp")
    anchor = None
    if ts:
        try:
            anchor = datetime.fromisoformat(ts)
        except ValueError:
            anchor = None
    if anchor and anchor.tzinfo is None:
        anchor = anchor.replace(tzinfo=timezone.utc)
    if anchor:
        engine_state.daily_anchor = anchor
        if anchor.date() != datetime.now(timezone.utc).date():
            engine_state.trades_today = 0
            engine_state.buy_trades_today = 0
            engine_state.sell_trades_today = 0
    entry_event = (
        session.query(EventRecord)
        .filter(EventRecord.event_type == "ENTRY")
        .filter(_mode_filter(EventRecord.mode, mode))
        .order_by(EventRecord.id.desc())
        .first()
    )
    if entry_event:
        last_trade = entry_event.timestamp
        if last_trade and last_trade.tzinfo is None:
            last_trade = last_trade.replace(tzinfo=timezone.utc)
        engine_state.last_trade_time = last_trade
    entry_events = (
        session.query(EventRecord)
        .filter(EventRecord.event_type == "ENTRY")
        .filter(_mode_filter(EventRecord.mode, mode))
        .order_by(EventRecord.id.desc())
        .all()
    )
    for event in entry_events:
        metadata = event.metadata_json or {}
        instrument = metadata.get("instrument")
        price = metadata.get("price")
        if instrument and price is not None and instrument not in engine_state.last_entry_price:
            try:
                engine_state.last_entry_price[instrument] = float(price)
            except (TypeError, ValueError):
                continue
    logger.info(
        "Restored engine counters.",
        extra={
            "event_code": "ENGINE_RESTORE",
            "metadata": {
                "trades_today": engine_state.trades_today,
                "buy_trades_today": engine_state.buy_trades_today,
                "sell_trades_today": engine_state.sell_trades_today,
            },
        },
    )


def _position_key(position) -> tuple:
    return (position.instrument, position.side, position.opened_at.isoformat())


def _close_key(position) -> tuple:
    closed_at = position.closed_at.isoformat() if position.closed_at else "open"
    return (position.instrument, position.side, position.opened_at.isoformat(), closed_at)


def _resolve_et_tz() -> timezone:
    try:
        return ZoneInfo("America/New_York")
    except ZoneInfoNotFoundError:
        return timezone.utc


def _start_of_et_day(now: datetime | None = None) -> datetime:
    if now is None:
        now = datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    et = _resolve_et_tz()
    local_now = now.astimezone(et)
    local_start = local_now.replace(hour=0, minute=0, second=0, microsecond=0)
    return local_start.astimezone(timezone.utc)


def _parse_oanda_time(raw: str | None) -> datetime:
    if not raw:
        return datetime.utcnow()
    value = str(raw)
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return datetime.utcnow()
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed


def _txn_exists(session, txn_id: str | int | None, event_type: str) -> bool:
    if not txn_id:
        return False
    try:
        return (
            session.query(EventRecord.id)
            .filter(EventRecord.event_type == event_type)
            .filter(_mode_filter(EventRecord.mode, settings.data_mode))
            .filter(EventRecord.metadata_json.op("->>")("txn_id") == str(txn_id))
            .first()
            is not None
        )
    except Exception:  # noqa: BLE001
        return False


def _store_oanda_event(event_type: str, message: str, txn: dict) -> None:
    metadata = dict(txn)
    metadata["txn_id"] = txn.get("id")
    if not metadata.get("ticket"):
        metadata["ticket"] = txn.get("id")
    if "position_side" not in metadata:
        units = txn.get("units")
        try:
            units_val = float(units)
        except (TypeError, ValueError):
            units_val = 0.0
        if units_val > 0:
            metadata["position_side"] = "BUY"
        elif units_val < 0:
            metadata["position_side"] = "SELL"
    session = SessionLocal()
    try:
        if _txn_exists(session, txn.get("id"), event_type):
            return
        session.add(
            EventRecord(
                timestamp=_parse_oanda_time(txn.get("time")),
                event_type=event_type,
                message=message,
                metadata_json=metadata,
                mode=settings.data_mode,
            )
        )
        session.commit()
    finally:
        session.close()


def _record_worker_event(event_type: str, message: str, metadata: dict | None = None) -> None:
    session = SessionLocal()
    try:
        session.add(
            EventRecord(
                timestamp=datetime.utcnow(),
                event_type=event_type,
                message=message,
                metadata_json=metadata or {},
                mode=settings.data_mode,
            )
        )
        session.commit()
    finally:
        session.close()


def _sync_trade_counts_from_fills(
    engine_state: TradeEngine,
    client: OandaClient | None,
) -> None:
    if client is None:
        return
    _sync_oanda_transactions(engine_state, client)


def _sync_closed_trades_today(client: OandaClient | None) -> None:
    if client is None:
        return
    _sync_oanda_transactions(None, client)


def _sync_oanda_transactions(
    engine_state: TradeEngine | None,
    client: OandaClient,
) -> None:
    start_time = _start_of_et_day()
    since_id: int | None = None
    if engine_state is not None:
        since_id = engine_state.last_oanda_tx_id
    try:
        transactions: list[dict]
        last_id: int | None = None
        if since_id is None:
            summary = client.get_account_summary()
            last_tx = summary.get("lastTransactionID") or summary.get("lastTransactionId")
            try:
                last_id = int(last_tx) if last_tx is not None else None
            except (TypeError, ValueError):
                last_id = None
            seed_id = max(0, (last_id or 0) - 2000)
            transactions = client.get_transactions_since_id(seed_id)
        else:
            transactions = client.get_transactions_since_id(since_id)
        if transactions:
            for item in transactions:
                try:
                    txn_id = int(item.get("id"))
                except (TypeError, ValueError):
                    continue
                if last_id is None or txn_id > last_id:
                    last_id = txn_id
        if engine_state is not None and last_id is not None:
            engine_state.last_oanda_tx_id = last_id
    except Exception as exc:  # noqa: BLE001
        logger.error(
            "Failed to sync OANDA transactions.",
            extra={"event_code": "ORDER_FILLS_FAILED", "metadata": {"error": str(exc)}},
        )
        _record_worker_event(
            "OANDA_POLL_FAILED",
            "OANDA transaction sync failed.",
            {"stage": "transactions", "error": str(exc)},
        )
        return

    if not transactions:
        return

    fills: list[dict] = []
    closes: list[dict] = []
    for item in transactions:
        if item.get("type") != "ORDER_FILL":
            continue
        ts = _parse_oanda_time(item.get("time"))
        if ts < start_time:
            continue
        trade_opened = item.get("tradeOpened") or {}
        trade_closed = item.get("tradeClosed") or item.get("tradeReduced") or {}
        trades_closed = item.get("tradesClosed") or []
        if trade_opened:
            fills.append(
                {
                    "id": item.get("id"),
                    "time": item.get("time"),
                    "instrument": item.get("instrument"),
                    "units": item.get("units"),
                    "price": item.get("price"),
                    "order_id": item.get("orderID"),
                    "trade_id": trade_opened.get("tradeID") or trade_opened.get("id"),
                }
            )
        if trade_closed:
            closes.append(
                {
                    "id": item.get("id"),
                    "time": item.get("time"),
                    "instrument": item.get("instrument"),
                    "units": item.get("units"),
                    "price": item.get("price"),
                    "order_id": item.get("orderID"),
                    "trade_id": trade_closed.get("tradeID") or trade_closed.get("id"),
                    "profit": item.get("pl") or item.get("realizedPL"),
                }
            )
        for closed in trades_closed:
            closes.append(
                {
                    "id": item.get("id"),
                    "time": item.get("time"),
                    "instrument": item.get("instrument"),
                    "units": closed.get("units") or item.get("units"),
                    "price": item.get("price"),
                    "order_id": item.get("orderID"),
                    "trade_id": closed.get("tradeID") or closed.get("id"),
                    "profit": closed.get("realizedPL") or item.get("pl") or item.get("realizedPL"),
                }
            )

    for txn in fills:
        _store_oanda_event("OANDA_ORDER_FILL", "OANDA order fill.", txn)
    for txn in closes:
        _store_oanda_event("OANDA_TRADE_CLOSE", "OANDA trade close.", txn)

    if engine_state is None:
        return
    trades_today = 0
    buy_trades_today = 0
    sell_trades_today = 0
    for item in fills:
        units_raw = item.get("units")
        try:
            units = float(units_raw)
        except (TypeError, ValueError):
            continue
        trades_today += 1
        if units > 0:
            buy_trades_today += 1
        elif units < 0:
            sell_trades_today += 1
    engine_state.trades_today = trades_today
    engine_state.buy_trades_today = buy_trades_today
    engine_state.sell_trades_today = sell_trades_today


def _build_entry_order(signal: EntrySignal) -> dict:
    units = signal.units if signal.side == "BUY" else -signal.units
    if signal.side == "BUY":
        limit_price = round(signal.price - signal.gap, 3)
    else:
        limit_price = round(signal.price + signal.gap, 3)
    limit_price = _snap_to_gap(limit_price, signal.gap)
    return {
        "instrument": signal.instrument,
        "units": units,
        "order_type": "LIMIT",
        "price": limit_price,
    }


def _build_exit_order(signal: ExitSignal) -> dict:
    units = -signal.units if signal.side == "BUY" else signal.units
    return {
        "instrument": signal.instrument,
        "units": units,
        "order_type": "MARKET",
        "reduce_only": True,
    }


def _apply_take_profit(order: dict, settings: Settings) -> None:
    if order.get("reduce_only"):
        return
    try:
        price = float(order.get("price"))
        units = float(order.get("units", 0))
        offset = float(settings.profit_per_barrel)
    except (TypeError, ValueError):
        return
    if units == 0 or offset <= 0:
        return
    target = price + offset if units > 0 else price - offset
    order["take_profit_price"] = round(target, 3)


def _resolve_limit(settings: Settings, controls: dict, key: str) -> int:
    if isinstance(controls, dict) and key in controls:
        try:
            return int(controls[key])
        except (TypeError, ValueError):
            pass
    return int(getattr(settings, key))


def _order_units(order: dict) -> float:
    try:
        return float(order.get("units", 0))
    except (TypeError, ValueError):
        return 0.0


def _count_pending_limit_orders(pending_orders: list[dict]) -> int:
    count = 0
    for order in pending_orders or []:
        order_type = str(order.get("type", "")).upper()
        if order_type == "LIMIT":
            count += 1
    return count


def _is_exit_order(order: dict) -> bool:
    return bool(order.get("reduce_only"))


def _snap_to_gap(price: float, gap: float) -> float:
    if gap <= 0:
        return round(price, 3)
    try:
        price_dec = Decimal(str(price))
        gap_dec = Decimal(str(gap))
        snapped = (price_dec / gap_dec).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * gap_dec
    except (InvalidOperation, ZeroDivisionError):
        return round(price, 3)
    return float(snapped.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))


def _price_on_gap(price: float, gap: float) -> bool:
    if gap <= 0:
        return True
    snapped = _snap_to_gap(price, gap)
    return abs(price - snapped) <= 0.01


def _audit_gap_compliance(client: OandaClient | None, pending_orders: list[dict], settings: Settings) -> None:
    # One-time audit of broker state vs configured min gaps.
    if client is None:
        return
    gap_map = {
        settings.instrument_wti: settings.min_wti_gap,
        settings.instrument_brent: settings.min_brent_gap,
    }
    for order in pending_orders or []:
        if str(order.get("type", "")).upper() != "LIMIT":
            continue
        instrument = order.get("instrument")
        gap = gap_map.get(instrument)
        if gap is None:
            continue
        try:
            price = float(order.get("price"))
        except (TypeError, ValueError):
            continue
        if not _price_on_gap(price, gap):
            logger.warning(
                "Pending LIMIT order off gap grid.",
                extra={
                    "event_code": "ORDER_GAP_VIOLATION",
                    "metadata": {"id": order.get("id"), "instrument": instrument, "price": price, "gap": gap},
                },
            )
    try:
        trades = client.get_open_trades()
    except Exception as exc:  # noqa: BLE001
        logger.error(
            "Failed to audit take-profit gap compliance.",
            extra={"event_code": "TP_AUDIT_FAILED", "metadata": {"error": str(exc)}},
        )
        return
    for trade in trades:
        instrument = trade.get("instrument")
        gap = gap_map.get(instrument)
        if gap is None:
            continue
        price = trade.get("take_profit_price")
        if price is None:
            continue
        try:
            price_val = float(price)
        except (TypeError, ValueError):
            continue
        if not _price_on_gap(price_val, gap):
            logger.warning(
                "Take-profit order off gap grid.",
                extra={
                    "event_code": "TP_GAP_VIOLATION",
                    "metadata": {
                        "trade_id": trade.get("trade_id"),
                        "ticket": trade.get("take_profit_order_id"),
                        "instrument": instrument,
                        "price": price_val,
                        "gap": gap,
                    },
                },
            )


def _can_submit_order(
    order: dict,
    engine: TradeEngine,
    settings: Settings,
    controls: dict,
    pending_orders: list[dict],
) -> bool:
    if _is_exit_order(order):
        return True
    units = _order_units(order)
    if units == 0:
        return False
    max_limit_orders = _resolve_limit(settings, controls, "max_limit_orders")
    pending_limit_orders = _count_pending_limit_orders(pending_orders)
    if pending_limit_orders >= max_limit_orders:
        logger.info(
            "Order blocked: max limit orders reached.",
            extra={
                "event_code": "LIMIT_ORDER_CAP",
                "metadata": {
                    "pending_limit_orders": pending_limit_orders,
                    "max_limit_orders": max_limit_orders,
                },
            },
        )
        return False
    max_trades = _resolve_limit(settings, controls, "max_trades_per_day")
    max_side = _resolve_limit(settings, controls, "max_trades_per_side")
    side = "BUY" if units > 0 else "SELL"
    if engine.trades_today + 1 > max_trades:
        logger.info(
            "Order blocked: max trades per day reached.",
            extra={
                "event_code": "TRADE_LIMIT",
                "metadata": {
                    "instrument": order.get("instrument"),
                    "side": side,
                    "trades_today": engine.trades_today,
                    "max_trades_per_day": max_trades,
                },
            },
        )
        return False
    side_count = engine.buy_trades_today if units > 0 else engine.sell_trades_today
    if side_count + 1 > max_side:
        logger.info(
            "Order blocked: max trades per side reached.",
            extra={
                "event_code": "SIDE_LIMIT",
                "metadata": {
                    "instrument": order.get("instrument"),
                    "side": side,
                    "side_trades_today": side_count,
                    "max_trades_per_side": max_side,
                },
            },
        )
        return False
    return True


def _register_entry_intent(engine: TradeEngine, signal: EntrySignal) -> None:
    engine.last_entry_price[signal.instrument] = signal.price
    engine.last_trade_time = datetime.now(timezone.utc)


def _register_filled_entry(engine: TradeEngine, units: float) -> None:
    if units == 0:
        return
    engine.trades_today += 1
    if units > 0:
        engine.buy_trades_today += 1
    else:
        engine.sell_trades_today += 1
    engine.last_trade_time = datetime.now(timezone.utc)


def _pending_take_profit_orders(pending_orders: list[dict], trade_id: str | None) -> list[dict]:
    if not pending_orders or not trade_id:
        return []
    results = []
    for order in pending_orders:
        order_type = str(order.get("type", "")).upper()
        if not order_type.startswith("TAKE_PROFIT"):
            continue
        if trade_id and str(order.get("trade_id", "")) != str(trade_id):
            continue
        results.append(order)
    return results


def _desired_take_profit(position: Position, settings: Settings) -> float | None:
    if settings.profit_per_barrel <= 0:
        return None
    if position.side == "BUY":
        return round(position.entry_price + settings.profit_per_barrel, 3)
    return round(position.entry_price - settings.profit_per_barrel, 3)


def _place_take_profit(
    client: OandaClient | None,
    position: Position,
    price: float,
    dry_run: bool,
) -> None:
    if client is None or dry_run:
        logger.info(
            "Dry-run take-profit.",
            extra={
                "event_code": "TP_DRY_RUN",
                "metadata": {"instrument": position.instrument, "trade_id": position.trade_id, "price": price},
            },
        )
        return
    if not position.trade_id:
        logger.warning(
            "Trade ID missing; cannot place take-profit.",
            extra={"event_code": "TP_MISSING_TRADE_ID", "metadata": {"instrument": position.instrument}},
        )
        return
    order = {"order_type": "TAKE_PROFIT", "trade_id": position.trade_id, "price": price}
    try:
        response = client.place_order(order)
        logger.info(
            "Take-profit placed.",
            extra={"event_code": "TP_PLACED", "metadata": {"order": order, "response": response}},
        )
    except Exception as exc:  # noqa: BLE001
        response_meta = {}
        if isinstance(exc, requests.HTTPError) and exc.response is not None:
            try:
                response_body = exc.response.json()
            except ValueError:
                response_body = exc.response.text
            response_meta = {
                "status_code": exc.response.status_code,
                "response": response_body,
            }
        logger.error(
            "Take-profit placement failed.",
            extra={
                "event_code": "TP_FAILED",
                "metadata": {"order": order, "error": str(exc), **response_meta},
            },
        )


def _sync_take_profit_orders(
    state,
    client: OandaClient | None,
    pending_orders: list[dict],
    settings: Settings,
    dry_run: bool,
) -> None:
    _ = (state, client, pending_orders, settings, dry_run)
    # TP is attached only on entry via takeProfitOnFill.
    # We no longer cancel/replace TP orders after entry.
    return

    if state.last_tick is None:
        return
    for position in state.positions:
        if not position.is_open() or position.exit_pending:
            continue
        desired = _desired_take_profit(position, settings)
        if desired is None:
            continue
        current_price = state.last_tick.wti if position.instrument == settings.instrument_wti else state.last_tick.brent
        if position.side == "BUY" and desired <= current_price:
            continue
        if position.side == "SELL" and desired >= current_price:
            continue
        _place_take_profit(client, position, desired, dry_run)


def _cancel_take_profit_orders(
    client: OandaClient | None,
    pending_orders: list[dict],
    trade_id: str | None,
    dry_run: bool,
) -> None:
    if client is None or dry_run or not trade_id:
        return
    for order in _pending_take_profit_orders(pending_orders, trade_id):
        order_id = order.get("id")
        if not order_id:
            continue
        try:
            client.cancel_order(str(order_id))
            logger.info(
                "Cancelled take-profit order.",
                extra={
                    "event_code": "TP_CANCEL",
                    "metadata": {"id": order_id, "trade_id": trade_id},
                },
            )
        except Exception as exc:  # noqa: BLE001
            logger.error(
                "Failed to cancel take-profit order.",
                extra={"event_code": "TP_CANCEL_FAILED", "metadata": {"id": order_id, "error": str(exc)}},
            )


def _resolve_gap(instrument: str, settings: Settings, controls: dict) -> float:
    if instrument == settings.instrument_wti:
        value = controls.get("min_wti_gap", settings.min_wti_gap)
    elif instrument == settings.instrument_brent:
        value = controls.get("min_brent_gap", settings.min_brent_gap)
    else:
        value = settings.min_wti_gap
    try:
        return float(value)
    except (TypeError, ValueError):
        return settings.min_wti_gap


def _compute_correlation(returns_wti: list[float], returns_brent: list[float]) -> float:
    if len(returns_wti) < 2 or len(returns_brent) < 2:
        return 1.0
    wti_mean = sum(returns_wti) / len(returns_wti)
    brent_mean = sum(returns_brent) / len(returns_brent)
    cov = sum(
        (a - wti_mean) * (b - brent_mean)
        for a, b in zip(returns_wti, returns_brent)
    )
    wti_var = sum((a - wti_mean) ** 2 for a in returns_wti)
    brent_var = sum((b - brent_mean) ** 2 for b in returns_brent)
    if wti_var == 0 or brent_var == 0:
        return 1.0
    return cov / (wti_var**0.5 * brent_var**0.5)


def _compute_candle_indicators(
    wti_candles: list[dict],
    brent_candles: list[dict],
    settings_local: Settings,
) -> dict | None:
    if not wti_candles or not brent_candles:
        return None
    wti_closes = [c["close"] for c in wti_candles]
    brent_closes = [c["close"] for c in brent_candles]
    wti_highs = [c["high"] for c in wti_candles]
    wti_lows = [c["low"] for c in wti_candles]

    atr_short = ATR(14)
    atr_long = ATR(30)

    for high, low, close in zip(wti_highs, wti_lows, wti_closes):
        atr_short.update(high, low, close)
        atr_long.update(high, low, close)

    atr_ratio = 1.0
    if atr_long.value:
        atr_ratio = atr_short.value / atr_long.value if atr_long.value else 1.0

    lookback = min(
        settings_local.indicator_correlation_lookback,
        len(wti_closes) - 1,
        len(brent_closes) - 1,
    )
    if lookback < 2:
        correlation = 1.0
    else:
        wti_returns = [
            wti_closes[i] - wti_closes[i - 1] for i in range(-lookback, 0)
        ]
        brent_returns = [
            brent_closes[i] - brent_closes[i - 1] for i in range(-lookback, 0)
        ]
        correlation = _compute_correlation(wti_returns, brent_returns)

    return {
        "atr_ratio": atr_ratio,
        "correlation": correlation,
        "source": settings_local.indicator_source,
    }


def _record_execution_event(
    event_type: str,
    message: str,
    order: dict,
    response: dict | None,
    extra_metadata: dict | None = None,
) -> None:
    metadata = {
        "instrument": order.get("instrument"),
        "units": order.get("units"),
        "order_type": order.get("order_type"),
        "reduce_only": order.get("reduce_only", False),
        "take_profit_price": order.get("take_profit_price"),
        "order_price": order.get("price"),
    }
    if extra_metadata:
        metadata.update(extra_metadata)
    if response:
        fill = response.get("orderFillTransaction") or {}
        if fill:
            metadata.update(
                {
                    "fill_price": fill.get("price"),
                    "fill_time": fill.get("time"),
                    "trade_id": (fill.get("tradeOpened") or {}).get("tradeID"),
                    "order_id": fill.get("orderID"),
                }
            )
            ticket_value = fill.get("orderID") or fill.get("id")
            if ticket_value:
                metadata["ticket"] = ticket_value
            pl_value = fill.get("pl")
            if pl_value is not None:
                try:
                    metadata["profit"] = float(pl_value)
                except (TypeError, ValueError):
                    metadata["profit"] = pl_value
        order_tx = response.get("orderCreateTransaction") or {}
        if order_tx:
            metadata.setdefault("ticket", order_tx.get("id"))
            metadata.setdefault("order_price", order_tx.get("price"))
    session = SessionLocal()
    try:
        session.add(
            EventRecord(
                timestamp=datetime.utcnow(),
                event_type=event_type,
                message=message,
                metadata_json=metadata,
                mode=settings.data_mode,
            )
        )
        session.commit()
    finally:
        session.close()


def _apply_fill_to_engine(
    engine_state: TradeEngine,
    instrument: str,
    units: float,
    response: dict | None,
) -> None:
    if response is None:
        return
    fill = response.get("orderFillTransaction")
    if not fill:
        return
    try:
        price = float(fill.get("price"))
    except (TypeError, ValueError):
        return
    side = "BUY" if units > 0 else "SELL"
    now = datetime.now(timezone.utc)
    trade_id = None
    ticket_id = fill.get("orderID") or fill.get("id")
    trade_opened = fill.get("tradeOpened") or {}
    if isinstance(trade_opened, dict):
        trade_id = trade_opened.get("tradeID") or trade_opened.get("id")
    if ticket_id is None:
        create_txn = response.get("orderCreateTransaction") or {}
        if isinstance(create_txn, dict):
            ticket_id = create_txn.get("id")
    position = Position(
        instrument=instrument,
        side=side,
        units=abs(int(units)),
        entry_price=price,
        opened_at=now,
        trade_id=str(trade_id) if trade_id is not None else None,
        ticket_id=str(ticket_id) if ticket_id is not None else None,
        peak_price=price if side == "BUY" else None,
        trough_price=price if side == "SELL" else None,
    )
    engine_state.positions.append(position)
    engine_state.last_entry_price[instrument] = price
    _register_filled_entry(engine_state, units)
    engine_state._log(
        "ENTRY",
        f"Opened {side} {instrument} @ {price}",
        {"instrument": instrument, "price": price},
    )


def _apply_exit_fill_to_engine(
    engine_state: TradeEngine,
    response: dict | None,
    fallback: tuple[str, str] | None = None,
) -> None:
    if response is None:
        return
    fill = response.get("orderFillTransaction") or {}
    if not fill:
        return
    trade_closed = fill.get("tradeClosed") or fill.get("tradeReduced") or {}
    trade_id = None
    if isinstance(trade_closed, dict):
        trade_id = trade_closed.get("tradeID") or trade_closed.get("id")
    if not trade_id and fallback is None:
        return
    try:
        price = float(fill.get("price"))
    except (TypeError, ValueError):
        return
    now = datetime.now(timezone.utc)
    for position in engine_state.positions:
        if not position.is_open():
            continue
        if trade_id:
            if position.trade_id and str(position.trade_id) != str(trade_id):
                continue
        elif fallback:
            instrument, side = fallback
            if position.instrument != instrument or position.side != side:
                continue
        pnl = engine_state._calculate_pnl(position, price)
        engine_state._close_position(position, price, pnl, now)
        break


def _pending_conflict(
    pending_orders: list[dict],
    instrument: str,
    units: float,
    price: float,
    gap: float,
) -> bool:
    if not pending_orders:
        return False
    for order in pending_orders:
        if order.get("instrument") != instrument:
            continue
        order_type = str(order.get("type", "")).upper()
        if order_type not in ("LIMIT", "STOP", "MARKET_IF_TOUCHED"):
            continue
        try:
            order_units = float(order.get("units", 0))
        except (TypeError, ValueError):
            continue
        if order_units == 0 or (order_units > 0) != (units > 0):
            continue
        try:
            order_price = float(order.get("price"))
        except (TypeError, ValueError):
            continue
        if abs(order_price - price) < gap:
            return True
    return False


def _target_conflicts_with_positions(
    open_positions: list[Position],
    target_price: float,
    gap: float,
) -> bool:
    return any(abs(p.entry_price - target_price) < gap for p in open_positions)


def _resolve_target_gap_price(
    instrument: str,
    side: str,
    gap: float,
    state,
    open_positions: list[Position],
    settings: Settings,
) -> float | None:
    if not open_positions or state.last_tick is None:
        return None
    price = state.last_tick.wti if instrument == settings.instrument_wti else state.last_tick.brent
    nearest_entry = min(open_positions, key=lambda p: abs(p.entry_price - price)).entry_price
    target_price = nearest_entry - gap if side == "BUY" else nearest_entry + gap
    return _snap_to_gap(target_price, gap)


def _resolve_resting_order_type(
    instrument: str,
    side: str,
    target_price: float,
    state,
    settings: Settings,
) -> str:
    _ = (instrument, side, target_price, state, settings)
    return "LIMIT"


def _cancel_stop_orders(
    client: OandaClient | None,
    pending_orders: list[dict],
    dry_run: bool,
) -> list[dict]:
    if client is None or dry_run or not pending_orders:
        return pending_orders
    remaining = []
    for order in pending_orders:
        order_type = str(order.get("type", "")).upper()
        if order_type.startswith("STOP") or order_type == "MARKET_IF_TOUCHED":
            order_id = order.get("id")
            if order_id:
                try:
                    client.cancel_order(str(order_id))
                    logger.info(
                        "Cancelled pending stop order.",
                        extra={
                            "event_code": "PENDING_STOP_CANCEL",
                            "metadata": {"id": order_id, "instrument": order.get("instrument"), "type": order_type},
                        },
                    )
                    continue
                except Exception as exc:  # noqa: BLE001
                    logger.error(
                        "Failed to cancel pending stop order.",
                        extra={
                            "event_code": "PENDING_STOP_CANCEL_FAILED",
                            "metadata": {"id": order_id, "error": str(exc)},
                        },
                    )
            remaining.append(order)
            continue
        remaining.append(order)
    return remaining


def _cancel_replace_gap_orders(
    client: OandaClient | None,
    pending_orders: list[dict],
    state,
    settings: Settings,
    controls: dict,
    dry_run: bool,
    engine: TradeEngine,
) -> None:
    if client is None or dry_run:
        return
    if not pending_orders or state.last_tick is None:
        return
    for instrument, side in (
        (settings.instrument_wti, "BUY"),
        (settings.instrument_brent, "SELL"),
    ):
        open_positions = [
            p
            for p in state.positions
            if p.instrument == instrument and p.is_open() and p.side == side
        ]
        if not open_positions:
            continue
        gap = _resolve_gap(instrument, settings, controls)
        target_price = _resolve_target_gap_price(
            instrument, side, gap, state, open_positions, settings
        )
        if target_price is None:
            continue
        if _target_conflicts_with_positions(open_positions, target_price, gap):
            logger.info(
                "Resting order skipped: target within gap of open position.",
                extra={
                    "event_code": "RESTING_SKIP_GAP",
                    "metadata": {"instrument": instrument, "side": side, "price": target_price, "gap": gap},
                },
            )
            continue
        drift_threshold = max(0.05, gap * 0.5)
        cancel_ids = []
        target_orders = []
        for order in pending_orders:
            if order.get("instrument") != instrument:
                continue
            order_type = str(order.get("type", "")).upper()
            if order_type not in ("LIMIT", "STOP", "MARKET_IF_TOUCHED"):
                continue
            try:
                units = float(order.get("units", 0))
                order_price = float(order.get("price"))
            except (TypeError, ValueError):
                continue
            if units == 0:
                continue
            order_side = "BUY" if units > 0 else "SELL"
            if order_side != side:
                continue
            if abs(order_price - target_price) <= drift_threshold:
                target_orders.append(order)
                continue
            nearest_entry = min(open_positions, key=lambda p: abs(p.entry_price - order_price)).entry_price
            if abs(order_price - nearest_entry) < gap or abs(order_price - target_price) > drift_threshold:
                if order.get("id"):
                    cancel_ids.append(order["id"])
        has_target = bool(target_orders)
        if len(target_orders) > 1:
            def _order_sort_key(item: dict) -> tuple:
                created_at = item.get("created_at")
                if not isinstance(created_at, str):
                    created_at = ""
                order_id = item.get("id")
                try:
                    order_id_value = int(order_id)
                except (TypeError, ValueError):
                    order_id_value = -1
                return (created_at, order_id_value)

            keep_order = max(target_orders, key=_order_sort_key)
            for order in target_orders:
                if order is keep_order:
                    continue
                order_id = order.get("id")
                if order_id:
                    cancel_ids.append(order_id)
        for order_id in dict.fromkeys(cancel_ids):
            try:
                client.cancel_order(str(order_id))
                logger.info(
                    "Cancelled resting order.",
                    extra={
                        "event_code": "RESTING_CANCEL",
                        "metadata": {"id": order_id, "instrument": instrument},
                    },
                )
            except Exception as exc:  # noqa: BLE001
                logger.error(
                    "Failed to cancel resting order.",
                    extra={"event_code": "RESTING_CANCEL_FAILED", "metadata": {"id": order_id, "error": str(exc)}},
                )
        if has_target:
            continue
        order_type = _resolve_resting_order_type(instrument, side, target_price, state, settings)
        units = settings.default_units if side == "BUY" else -settings.default_units
        order = {
            "instrument": instrument,
            "units": units,
            "order_type": order_type,
            "price": target_price,
        }
        _apply_take_profit(order, settings)
        if not _can_submit_order(order, engine, settings, controls, pending_orders):
            continue
        try:
            response = client.place_order(order)
            logger.info(
                "Replaced resting order for gap drift.",
                extra={"event_code": "RESTING_REPLACE", "metadata": {"order": order, "response": response}},
            )
            _apply_fill_to_engine(engine, instrument, units, response)
        except Exception as exc:  # noqa: BLE001
            logger.error(
                "Failed to replace resting order.",
                extra={"event_code": "RESTING_REPLACE_FAILED", "metadata": {"order": order, "error": str(exc)}},
            )


def _sync_resting_gap_orders(
    state,
    client: OandaClient | None,
    dry_run: bool,
    market_open: bool,
    pending_orders: list[dict],
    settings: Settings,
    controls: dict,
    engine: TradeEngine,
    sent_resting: set,
) -> None:
    if not market_open or state.last_tick is None:
        return
    if not state.events:
        return
    for event in state.events[-10:]:
        if event.event_type != "ENTRY_BLOCKED":
            continue
        if "price within gap of open position" not in event.message:
            continue
        meta = event.metadata or {}
        instrument = meta.get("instrument")
        side = meta.get("side")
        price = meta.get("price")
        gap = meta.get("gap")
        if not instrument or side not in ("BUY", "SELL"):
            continue
        try:
            price = float(price)
            gap = float(gap)
        except (TypeError, ValueError):
            continue
        open_positions = [
            p for p in state.positions if p.instrument == instrument and p.is_open()
        ]
        if not open_positions:
            continue
        nearest_entry = min(open_positions, key=lambda p: abs(p.entry_price - price)).entry_price
        target_price = nearest_entry - gap if side == "BUY" else nearest_entry + gap
        target_price = _snap_to_gap(target_price, gap)
        target_price = round(target_price, 3)
        if _target_conflicts_with_positions(open_positions, target_price, gap):
            logger.info(
                "Resting order skipped: target within gap of open position.",
                extra={
                    "event_code": "RESTING_SKIP_GAP",
                    "metadata": {"instrument": instrument, "side": side, "price": target_price, "gap": gap},
                },
            )
            continue
        units = settings.default_units if side == "BUY" else -settings.default_units
        if _pending_conflict(pending_orders, instrument, units, target_price, gap):
            continue
        key = (instrument, side, target_price)
        if key in sent_resting:
            continue
        order_type = _resolve_resting_order_type(instrument, side, target_price, state, settings)
        order = {
            "instrument": instrument,
            "units": units,
            "order_type": order_type,
            "price": target_price,
        }
        _apply_take_profit(order, settings)
        if not _can_submit_order(order, engine, settings, controls, pending_orders):
            continue
        entry_signal = EntrySignal(
            instrument=instrument,
            side=side,
            units=abs(int(units)),
            price=price,
            gap=gap,
            timestamp=state.timestamp,
        )
        if dry_run:
            logger.info(
                "Dry-run resting entry.",
                extra={"event_code": "RESTING_ENTRY_DRY_RUN", "metadata": order},
            )
            _register_entry_intent(engine, entry_signal)
            sent_resting.add(key)
        elif client is None:
            logger.info(
                "Mock resting entry.",
                extra={"event_code": "RESTING_ENTRY_MOCK", "metadata": order},
            )
            _register_entry_intent(engine, entry_signal)
            sent_resting.add(key)
        else:
            try:
                response = client.place_order(order)
                _register_entry_intent(engine, entry_signal)
                logger.info(
                    "Resting entry placed.",
                    extra={"event_code": "RESTING_ENTRY_SENT", "metadata": {"order": order, "response": response}},
                )
                _record_execution_event("RESTING_ENTRY_SENT", "Resting entry placed.", order, response)
                _apply_fill_to_engine(engine, instrument, units, response)
                sent_resting.add(key)
            except Exception as exc:  # noqa: BLE001
                logger.error(
                    "Resting entry failed.",
                    extra={"event_code": "RESTING_ENTRY_FAILED", "metadata": {"order": order, "error": str(exc)}},
                )


def _sync_ladder_orders(
    state,
    client: OandaClient | None,
    dry_run: bool,
    market_open: bool,
    pending_orders: list[dict],
    settings: Settings,
    controls: dict,
    engine: TradeEngine,
    sent_resting: set,
    sent_entries: set,
    last_ladder_time: float | None,
    ladder_cooldown_seconds: float,
    ladder_sent_prices: dict[tuple[str, str], tuple[float, float]],
) -> float | None:
    if not market_open or state.last_tick is None:
        return last_ladder_time
    now = time.time()
    if last_ladder_time is not None and (now - last_ladder_time) < ladder_cooldown_seconds:
        return last_ladder_time
    max_limit_orders = _resolve_limit(settings, controls, "max_limit_orders")
    pending_limit_orders = _count_pending_limit_orders(pending_orders)
    if max_limit_orders <= 0 or pending_limit_orders >= max_limit_orders:
        return last_ladder_time

    def side_for_instrument(inst: str) -> str | None:
        if inst == settings.instrument_wti:
            return "BUY" if settings.long_instrument == "WTI" else "SELL"
        if inst == settings.instrument_brent:
            return "BUY" if settings.long_instrument == "BRENT" else "SELL"
        return None

    instruments = (settings.instrument_wti, settings.instrument_brent)
    for instrument in instruments:
        side = side_for_instrument(instrument)
        if side is None:
            continue
        ladder_offsets = (-1, 1)
        gap = settings.min_wti_gap if instrument == settings.instrument_wti else settings.min_brent_gap
        current_price = state.last_tick.wti if instrument == settings.instrument_wti else state.last_tick.brent
        open_positions = [p for p in state.positions if p.instrument == instrument and p.is_open()]
        pending_same_side = []
        for order in pending_orders or []:
            if order.get("instrument") != instrument:
                continue
            if _is_exit_order(order):
                continue
            try:
                units = float(order.get("units", 0))
            except (TypeError, ValueError):
                continue
            if side == "BUY" and units <= 0:
                continue
            if side == "SELL" and units >= 0:
                continue
            price = order.get("price")
            if price is None:
                continue
            try:
                pending_same_side.append(float(price))
            except (TypeError, ValueError):
                continue
        position_prices = [p.entry_price for p in open_positions if p.entry_price is not None]
        anchor_candidates = pending_same_side + position_prices
        anchor_price = current_price
        if anchor_candidates:
            anchor_price = min(anchor_candidates, key=lambda p: abs(p - current_price))
        for offset in ladder_offsets:
            if pending_limit_orders >= max_limit_orders:
                return last_ladder_time
            now = time.time()
            if last_ladder_time is not None and (now - last_ladder_time) < ladder_cooldown_seconds:
                return last_ladder_time
            target_price = anchor_price + (offset * gap)
            target_price = _snap_to_gap(target_price, gap)
            target_price = round(target_price, 3)
            last_price = ladder_sent_prices.get((instrument, side))
            if last_price and last_price[0] == target_price:
                logger.info(
                    "Ladder order skipped: duplicate price.",
                    extra={
                        "event_code": "LADDER_SKIP_DUPLICATE",
                        "metadata": {"instrument": instrument, "side": side, "price": target_price},
                    },
                )
                continue
            if _target_conflicts_with_positions(open_positions, target_price, gap):
                logger.info(
                    "Ladder order skipped: target within gap of open position.",
                    extra={
                        "event_code": "LADDER_SKIP_GAP",
                        "metadata": {"instrument": instrument, "side": side, "price": target_price, "gap": gap},
                    },
                )
                continue
            units = settings.default_units if side == "BUY" else -settings.default_units
            if _pending_conflict(pending_orders, instrument, units, target_price, gap):
                continue
            entry_key = (instrument, side, target_price)
            if entry_key in sent_entries:
                continue
            key = (instrument, side, target_price, "LADDER")
            if key in sent_resting:
                continue
            order_type = "LIMIT"
            order = {
                "instrument": instrument,
                "units": units,
                "order_type": order_type,
                "price": target_price,
            }
            _apply_take_profit(order, settings)
            if not _can_submit_order(order, engine, settings, controls, pending_orders):
                continue
            if dry_run:
                logger.info(
                    "Dry-run ladder entry.",
                    extra={"event_code": "LADDER_ENTRY_DRY_RUN", "metadata": order},
                )
                sent_resting.add(key)
                sent_entries.add(entry_key)
                pending_limit_orders += 1
                ladder_sent_prices[(instrument, side)] = (target_price, time.time())
                last_ladder_time = time.time()
                return last_ladder_time
            elif client is None:
                logger.info(
                    "Mock ladder entry.",
                    extra={"event_code": "LADDER_ENTRY_MOCK", "metadata": order},
                )
                sent_resting.add(key)
                sent_entries.add(entry_key)
                pending_limit_orders += 1
                ladder_sent_prices[(instrument, side)] = (target_price, time.time())
                last_ladder_time = time.time()
                return last_ladder_time
            else:
                try:
                    response = client.place_order(order)
                    logger.info(
                        "Ladder entry placed.",
                        extra={"event_code": "LADDER_ENTRY_SENT", "metadata": {"order": order, "response": response}},
                    )
                    _record_execution_event("LADDER_ENTRY_SENT", "Ladder entry placed.", order, response)
                    _apply_fill_to_engine(engine, instrument, units, response)
                    sent_resting.add(key)
                    pending_limit_orders += 1
                    ladder_sent_prices[(instrument, side)] = (target_price, time.time())
                    sent_entries.add(entry_key)
                    last_ladder_time = time.time()
                    return last_ladder_time
                except Exception as exc:  # noqa: BLE001
                    logger.error(
                        "Ladder entry failed.",
                        extra={"event_code": "LADDER_ENTRY_FAILED", "metadata": {"order": order, "error": str(exc)}},
                    )
    return last_ladder_time


def _sync_engine_orders(
    state,
    client: OandaClient | None,
    dry_run: bool,
    sent_entries: set,
    sent_exits: set,
    sent_resting: set,
    market_open: bool,
    settings: Settings,
    controls: dict,
    engine: TradeEngine,
    pending_orders: list[dict],
    last_ladder_time: float | None,
    ladder_cooldown_seconds: float,
    ladder_sent_prices: dict[tuple[str, str], tuple[float, float]],
) -> float | None:
    if not market_open:
        return last_ladder_time
    if state.last_tick is None:
        return last_ladder_time
    for signal in state.entry_signals:
        order = _build_entry_order(signal)
        entry_key = (signal.instrument, signal.side, order.get("price"))
        if entry_key in sent_entries:
            continue
        if _pending_conflict(
            pending_orders,
            signal.instrument,
            float(order.get("units", 0)),
            float(order["price"]),
            signal.gap,
        ):
            continue
        _apply_take_profit(order, settings)
        if not _can_submit_order(order, engine, settings, controls, pending_orders):
            continue
        if dry_run:
            logger.info(
                "Dry-run auto entry.",
                extra={"event_code": "AUTO_ENTRY_DRY_RUN", "metadata": order},
            )
            _register_entry_intent(engine, signal)
            sent_entries.add(entry_key)
        elif client is None:
            logger.info(
                "Mock auto entry.",
                extra={"event_code": "AUTO_ENTRY_MOCK", "metadata": order},
            )
            _register_entry_intent(engine, signal)
            sent_entries.add(entry_key)
        else:
            try:
                response = client.place_order(order)
                _register_entry_intent(engine, signal)
                logger.info(
                    "Auto entry executed.",
                    extra={"event_code": "AUTO_ENTRY_SENT", "metadata": {"order": order, "response": response}},
                )
                _record_execution_event("AUTO_ENTRY_SENT", "Auto entry executed.", order, response)
                _apply_fill_to_engine(engine, signal.instrument, order.get("units", 0), response)
                sent_entries.add(entry_key)
            except Exception as exc:  # noqa: BLE001
                logger.error(
                    "Auto entry failed.",
                    extra={"event_code": "AUTO_ENTRY_FAILED", "metadata": {"order": order, "error": str(exc)}},
                )
    last_ladder_time = _sync_ladder_orders(
        state,
        client,
        dry_run,
        market_open,
        pending_orders,
        settings,
        controls,
        engine,
        sent_resting,
        sent_entries,
        last_ladder_time,
        ladder_cooldown_seconds,
        ladder_sent_prices,
    )
    return last_ladder_time
    for signal in state.exit_signals:
        exit_key = signal.trade_id or (
            signal.instrument,
            signal.side,
            signal.opened_at.isoformat(),
            signal.entry_price,
        )
        if exit_key in sent_exits:
            continue
        _cancel_take_profit_orders(client, pending_orders, signal.trade_id, dry_run)
        order = _build_exit_order(signal)
        if dry_run:
            logger.info(
                "Dry-run auto exit.",
                extra={"event_code": "AUTO_EXIT_DRY_RUN", "metadata": {"trade_id": signal.trade_id, "order": order}},
            )
            price = state.last_tick.wti if signal.instrument == settings.instrument_wti else state.last_tick.brent
            for position in engine.positions:
                if not position.is_open():
                    continue
                if signal.trade_id and position.trade_id != signal.trade_id:
                    continue
                pnl = engine._calculate_pnl(position, price)
                engine._close_position(position, price, pnl, state.timestamp)
                break
            sent_exits.add(exit_key)
        elif client is None:
            logger.info(
                "Mock auto exit.",
                extra={"event_code": "AUTO_EXIT_MOCK", "metadata": {"trade_id": signal.trade_id, "order": order}},
            )
            price = state.last_tick.wti if signal.instrument == settings.instrument_wti else state.last_tick.brent
            for position in engine.positions:
                if not position.is_open():
                    continue
                if signal.trade_id and position.trade_id != signal.trade_id:
                    continue
                pnl = engine._calculate_pnl(position, price)
                engine._close_position(position, price, pnl, state.timestamp)
                break
            sent_exits.add(exit_key)
        else:
            try:
                if not signal.trade_id:
                    response = client.place_order(order)
                    logger.warning(
                        "Market exit used without trade_id.",
                        extra={
                            "event_code": "EXIT_FALLBACK_MARKET",
                            "metadata": {"instrument": signal.instrument, "order": order},
                        },
                    )
                else:
                    response = client.close_trade(str(signal.trade_id))
                logger.info(
                    "Auto exit executed.",
                    extra={"event_code": "AUTO_EXIT_SENT", "metadata": {"trade_id": signal.trade_id, "order": order, "response": response}},
                )
                _record_execution_event(
                    "AUTO_EXIT_SENT",
                    "Auto exit executed.",
                    order,
                    response,
                    {"position_side": signal.side},
                )
                _apply_exit_fill_to_engine(engine, response, (signal.instrument, signal.side))
                sent_exits.add(exit_key)
            except Exception as exc:  # noqa: BLE001
                logger.error(
                    "Auto exit failed.",
                    extra={"event_code": "AUTO_EXIT_FAILED", "metadata": {"trade_id": signal.trade_id, "order": order, "error": str(exc)}},
                )
    _sync_resting_gap_orders(
        state,
        client,
        dry_run,
        market_open,
        pending_orders,
        settings,
        controls,
        engine,
        sent_resting,
    )
    _cancel_replace_gap_orders(
        client,
        pending_orders,
        state,
        settings,
        controls,
        dry_run,
        engine,
    )
    _sync_take_profit_orders(
        state,
        client,
        pending_orders,
        settings,
        dry_run,
    )


def _reconcile_open_positions(
    engine_state: TradeEngine,
    client: OandaClient | None,
    sent_entries: set,
    data_mode: str,
) -> int:
    if client is None:
        return 0
    try:
        positions = client.get_open_positions()
    except Exception as exc:  # noqa: BLE001
        logger.error(
            "Failed to reconcile open positions.",
            extra={"event_code": "RECONCILE_FAILED", "metadata": {"error": str(exc)}},
        )
        return 0
    if not positions:
        return 0
    now = datetime.now(timezone.utc)
    reconciled_events: list[dict] = []
    for item in positions:
        instrument = item.get("instrument")
        side = item.get("side")
        units = item.get("units")
        entry_price = item.get("entry_price")
        trade_id = item.get("trade_id")
        if not instrument or not side or not units:
            continue
        position = Position(
            instrument=instrument,
            side=side,
            units=int(units),
            entry_price=float(entry_price or 0.0),
            opened_at=now,
            trade_id=str(trade_id) if trade_id is not None else None,
            ticket_id=None,
            peak_price=float(entry_price or 0.0) if side == "BUY" else None,
            trough_price=float(entry_price or 0.0) if side == "SELL" else None,
        )
        engine_state.positions.append(position)
        engine_state.last_entry_price[instrument] = position.entry_price
        sent_entries.add(_position_key(position))
        metadata = {
            "instrument": instrument,
            "side": side,
            "units": int(units),
            "entry_price": float(entry_price or 0.0),
            "trade_id": str(trade_id) if trade_id is not None else None,
        }
        reconciled_events.append(metadata)
        logger.info(
            "Reconciled open position.",
            extra={"event_code": "RECONCILE_POSITION", "metadata": metadata},
        )
    if reconciled_events:
        session = SessionLocal()
        try:
            now = datetime.utcnow()
            for meta in reconciled_events:
                session.add(
                    EventRecord(
                        timestamp=now,
                        event_type="RECONCILE_POSITION",
                        message="Reconciled open position.",
                        metadata_json=meta,
                        mode=data_mode,
                    )
                )
            session.commit()
        finally:
            session.close()
    logger.info(
        "Reconciled live open positions.",
        extra={"event_code": "RECONCILE_OK", "metadata": {"count": len(positions)}},
    )
    return len(positions)


def _reconcile_open_trades(
    engine_state: TradeEngine,
    client: OandaClient | None,
    sent_entries: set,
    data_mode: str,
) -> int:
    if client is None:
        return 0
    try:
        trades = client.get_open_trades()
    except Exception as exc:  # noqa: BLE001
        logger.error(
            "Failed to reconcile open trades.",
            extra={"event_code": "RECONCILE_TRADES_FAILED", "metadata": {"error": str(exc)}},
        )
        return 0
    if not trades:
        return 0
    now = datetime.now(timezone.utc)
    reconciled_events: list[dict] = []
    for item in trades:
        instrument = item.get("instrument")
        side = item.get("side")
        units = item.get("units")
        entry_price = item.get("entry_price")
        trade_id = item.get("trade_id") or item.get("tradeID")
        unrealized_pl = item.get("unrealized_pl")
        if not instrument or not side or not units:
            continue
        position = Position(
            instrument=instrument,
            side=side,
            units=int(units),
            entry_price=float(entry_price or 0.0),
            opened_at=now,
            trade_id=str(trade_id) if trade_id is not None else None,
            ticket_id=None,
            peak_price=float(entry_price or 0.0) if side == "BUY" else None,
            trough_price=float(entry_price or 0.0) if side == "SELL" else None,
        )
        engine_state.positions.append(position)
        engine_state.last_entry_price[instrument] = position.entry_price
        sent_entries.add(_position_key(position))
        metadata = {
            "instrument": instrument,
            "side": side,
            "units": int(units),
            "entry_price": float(entry_price or 0.0),
            "trade_id": str(trade_id) if trade_id is not None else None,
        }
        if unrealized_pl is not None:
            metadata["pnl"] = float(unrealized_pl)
        reconciled_events.append(metadata)
        logger.info(
            "Reconciled open trade.",
            extra={"event_code": "RECONCILE_TRADE", "metadata": metadata},
        )
    if reconciled_events:
        session = SessionLocal()
        try:
            now = datetime.utcnow()
            for meta in reconciled_events:
                session.add(
                    EventRecord(
                        timestamp=now,
                        event_type="RECONCILE_TRADE",
                        message="Reconciled open trade.",
                        metadata_json=meta,
                        mode=data_mode,
                    )
                )
            session.commit()
        finally:
            session.close()
    logger.info(
        "Reconciled live open trades.",
        extra={"event_code": "RECONCILE_TRADES_OK", "metadata": {"count": len(trades)}},
    )
    return len(trades)


def _load_pending_orders(client: OandaClient | None) -> list[dict]:
    if client is None:
        return []
    try:
        return client.get_pending_orders()
    except Exception as exc:  # noqa: BLE001
        logger.error(
            "Failed to load pending orders.",
            extra={"event_code": "PENDING_ORDERS_FAILED", "metadata": {"error": str(exc)}},
        )
        return []


def _check_market_open(
    client: OandaClient | None,
    settings: Settings,
    last_market_state: bool | None,
) -> tuple[bool, dict]:
    if client is None:
        return True, {}
    instruments = [settings.instrument_wti, settings.instrument_brent]
    details: dict = {}
    pricing_status = None
    last_exc: Exception | None = None
    for attempt in range(2):
        try:
            pricing_status = client.get_pricing_status(instruments)
            last_exc = None
            break
        except Exception as exc:  # noqa: BLE001
            last_exc = exc
            if attempt == 0:
                time.sleep(1)
    if last_exc is not None:
        details["pricing_error"] = str(last_exc)
    if pricing_status:
        details["pricing_status"] = pricing_status

        def _is_tradeable(info: dict | None) -> bool:
            if not info:
                return False
            if info.get("tradeable") is True:
                return True
            return str(info.get("status", "")).lower() == "tradeable"

        market_open = all(_is_tradeable(pricing_status.get(inst)) for inst in instruments)
        details["tradeable"] = {inst: _is_tradeable(pricing_status.get(inst)) for inst in instruments}
        return market_open, details
    try:
        tradeable = None
        last_exc = None
        for attempt in range(2):
            try:
                tradeable = client.get_tradeable(instruments)
                last_exc = None
                break
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                if attempt == 0:
                    time.sleep(1)
        if last_exc is not None:
            raise last_exc
        market_open = all(tradeable.values())
        details["tradeable"] = tradeable
        return market_open, details
    except Exception as exc:  # noqa: BLE001
        details["tradeable_error"] = str(exc)
        details["market_open_unknown"] = True
        return (last_market_state if last_market_state is not None else True), details




def _shutdown_cleanup(client: OandaClient | None) -> None:
    if client is None:
        return
    try:
        pending = client.get_pending_orders()
    except Exception as exc:  # noqa: BLE001
        logger.error(
            "Failed to load pending orders for shutdown.",
            extra={"event_code": "SHUTDOWN_PENDING_FAILED", "metadata": {"error": str(exc)}},
        )
        pending = []
    try:
        trades = client.get_open_trades()
    except Exception as exc:  # noqa: BLE001
        logger.error(
            "Failed to load open trades for shutdown.",
            extra={"event_code": "SHUTDOWN_TRADES_FAILED", "metadata": {"error": str(exc)}},
        )
        trades = []
    logger.info(
        "Shutdown detected with open exposure; manual confirmation required to close.",
        extra={
            "event_code": "SHUTDOWN_REVIEW_REQUIRED",
            "metadata": {"pending_orders": len(pending), "open_trades": len(trades)},
        },
    )



def _persist_state(
    state,
    controls: dict,
    dry_run: bool,
    pending_orders: list[dict],
    market_open: bool,
    market_details: dict | None = None,
) -> None:
    payload = {
        "timestamp": state.timestamp.isoformat(),
        "status": state.status,
        "paused": state.paused,
        "shock": state.shock,
        "correlation": state.correlation,
        "atr_ratio": state.atr_ratio,
        "news_blackout": state.news_blackout,
        "dry_run": dry_run,
        "market_open": market_open,
        "market_details": market_details or {},
        "trades_today": state.trades_today,
        "buy_trades_today": state.buy_trades_today,
        "sell_trades_today": state.sell_trades_today,
        "last_oanda_tx_id": getattr(state, "last_oanda_tx_id", None),
        "account": {
            "balance": state.account.balance,
            "nav": state.account.nav,
            "equity": state.account.equity,
            "margin_used": state.account.margin_used,
            "revaluation_amount": state.account.revaluation_amount,
            "standard_closeout_value": state.account.standard_closeout_value,
        },
        "last_tick": {
            "timestamp": state.last_tick.timestamp.isoformat(),
            "wti": state.last_tick.wti,
            "brent": state.last_tick.brent,
            "spread": state.last_tick.spread,
        }
        if state.last_tick
        else None,
        "positions": [
            {
                "instrument": p.instrument,
                "side": p.side,
                "units": p.units,
                "entry_price": p.entry_price,
                "opened_at": p.opened_at.isoformat(),
                "trade_id": p.trade_id,
                "ticket_id": p.ticket_id,
                "peak_price": p.peak_price,
                "trough_price": p.trough_price,
                "closed_at": p.closed_at.isoformat() if p.closed_at else None,
                "close_price": p.close_price,
                "pnl": p.pnl,
                "exit_pending": p.exit_pending,
            }
            for p in state.positions
        ],
        "pending_orders": pending_orders,
        "controls": controls,
    }
    session = SessionLocal()
    try:
        record = EngineStateRecord(
            timestamp=datetime.utcnow(),
            status=state.status,
            payload=payload,
            mode=settings.data_mode,
        )
        session.add(record)
        for event in state.events[-10:]:
            session.add(
                EventRecord(
                    timestamp=event.timestamp,
                    event_type=event.event_type,
                    message=event.message,
                    metadata_json=event.metadata,
                    mode=settings.data_mode,
                )
            )
        session.commit()
    finally:
        session.close()


def _load_controls(session) -> dict:
    record = (
        session.query(ControlRecord)
        .filter(_mode_filter(ControlRecord.mode, settings.data_mode))
        .order_by(ControlRecord.id.desc())
        .first()
    )
    return record.payload if record else {}


def _apply_controls(settings: Settings, controls: dict) -> dict:
    updated = {}
    if not isinstance(controls, dict):
        return updated
    if "trading_enabled" in controls:
        updated["trading_enabled"] = bool(controls.get("trading_enabled"))
    if "pause_entries" in controls:
        updated["pause_entries"] = bool(controls.get("pause_entries"))
    for key in ("min_wti_gap", "min_brent_gap", "trailing_exit_gap", "max_combined_exposure_pct"):
        if key in controls:
            updated[key] = float(controls[key])
    for key in ("max_trades_per_day", "max_trades_per_side", "min_time_between_trades_min", "max_limit_orders"):
        if key in controls:
            updated[key] = int(controls[key])
    for key in ("spread_pause_threshold", "spread_resume_low", "spread_resume_high"):
        if key in controls:
            updated[key] = float(controls[key])
    if "correlation_min" in controls:
        updated["correlation_min"] = float(controls["correlation_min"])
    if "long_instrument" in controls:
        updated["long_instrument"] = str(controls["long_instrument"]).upper()
    if "short_instrument" in controls:
        updated["short_instrument"] = str(controls["short_instrument"]).upper()
    if updated.get("long_instrument") == updated.get("short_instrument"):
        updated["short_instrument"] = "BRENT" if updated["long_instrument"] == "WTI" else "WTI"
    for key, value in updated.items():
        setattr(settings, key, value)
    return updated


def run() -> None:

    _enforce_default_secrets()
    settings_local = Settings()
    engine_state = TradeEngine(settings_local)
    news_service = NewsService()
    session = SessionLocal()
    try:
        _restore_engine_state(engine_state, session)
        warm_ticks = _load_recent_ticks(session, settings_local.warm_start_ticks)
        if warm_ticks:
            engine_state.warm_start(warm_ticks)
            logger.info(
                "Warm-started indicators.",
                extra={"event_code": "WARM_START", "metadata": {"ticks": len(warm_ticks)}},
            )
    finally:
        session.close()
    client: OandaClient | None
    status_client: OandaClient | None = None
    pricing_client = OandaClient()
    client = None if settings.dry_run else pricing_client
    status_client = pricing_client
    account_service = OandaAccountService(pricing_client)
    price_feed = OandaPriceFeed(
        pricing_client,
        settings_local.instrument_wti,
        settings_local.instrument_brent,
    )
    logger.info(
        "Using OANDA data feed.",
        extra={"event_code": "OANDA_MODE"},
    )
    last_control_check = 0.0
    controls_state: dict = {}
    if settings.dry_run:
        logger.info(
            "Dry-run mode enabled; orders will not be sent to broker.",
            extra={"event_code": "DRY_RUN"},
        )
    logger.info(
        "Worker started.",
        extra={"event_code": "WORKER_START", "metadata": settings_local.as_public()},
    )
    _record_worker_start_event(settings_local.as_public())
    sent_entries: set = set()
    sent_exits: set = set()
    sent_resting: set = set()
    trade_count = _reconcile_open_trades(engine_state, client, sent_entries, settings.data_mode)
    if trade_count == 0:
        _reconcile_open_positions(engine_state, client, sent_entries, settings.data_mode)
    last_market_check = 0.0
    last_fills_check = 0.0
    market_open = True
    market_details: dict = {}
    last_market_state: bool | None = None
    pending_orders: list[dict] = []
    last_pending_state: bool | None = None
    shutting_down = False
    last_indicator_refresh = 0.0
    cached_indicators: dict | None = None
    external_warning_logged = False
    audit_done = False
    last_ladder_time: float | None = None
    ladder_cooldown_seconds = 5.0
    ladder_sent_prices: dict[tuple[str, str], tuple[float, float]] = {}
    last_candle_times: dict[str, datetime] = {}
    last_candle_error: str | None = None
    last_state = None

    def _handle_shutdown(signum, _frame) -> None:  # noqa: ANN001
        nonlocal shutting_down
        logger.info(
            "Shutdown signal received.",
            extra={"event_code": "WORKER_SHUTDOWN", "metadata": {"signal": signum}},
        )
        shutting_down = True

    signal.signal(signal.SIGTERM, _handle_shutdown)
    signal.signal(signal.SIGINT, _handle_shutdown)

    while True:
        if shutting_down:
            _shutdown_cleanup(client)
            break
        if time.time() - last_control_check >= settings.control_poll_seconds:
            session = SessionLocal()
            try:
                controls_state = {"trading_enabled": True}
                controls_state.update(_load_controls(session))
                applied = _apply_controls(settings_local, controls_state)
                if applied:
                    logger.info(
                        "Controls updated.",
                        extra={"event_code": "CONTROL_UPDATE", "metadata": applied},
                    )
            finally:
                session.close()
            last_control_check = time.time()
        if time.time() - last_market_check >= settings.control_poll_seconds:
            try:
                market_open, market_details = _check_market_open(
                    status_client,
                    settings_local,
                    last_market_state,
                )
            except Exception as exc:  # noqa: BLE001
                market_open = last_market_state if last_market_state is not None else True
                market_details = {"error": str(exc), "market_open_unknown": True}
                logger.error(
                    "Market status check failed.",
                    extra={"event_code": "MARKET_STATUS_FAILED", "metadata": market_details},
                )
            if last_market_state is None or market_open != last_market_state:
                if market_open:
                    engine_state._log("MARKET_OPEN", "Market open, trading enabled.", market_details)
                else:
                    engine_state._log("MARKET_CLOSED", "Market closed/paused, trading blocked.", market_details)
                last_market_state = market_open
            last_market_check = time.time()
            pending_orders = _load_pending_orders(status_client)
            pending_orders = _cancel_stop_orders(client, pending_orders, settings.dry_run)
            if not audit_done:
                _audit_gap_compliance(client, pending_orders, settings_local)
                audit_done = True
            has_pending = bool(pending_orders)
            if last_pending_state is None or has_pending != last_pending_state:
                if has_pending:
                    engine_state._log("PENDING_ORDERS", "Pending orders detected.", {"count": len(pending_orders)})
                else:
                    engine_state._log("PENDING_CLEAR", "No pending orders detected.")
            last_pending_state = has_pending
        if not market_open:
            if last_state is not None:
                _persist_state(last_state, controls_state, settings.dry_run, pending_orders, market_open, market_details)
            time.sleep(settings.off_market_poll_seconds)
            continue
        if time.time() - last_fills_check >= max(settings.control_poll_seconds, 15):
            _sync_trade_counts_from_fills(engine_state, client)
            last_fills_check = time.time()
        if settings_local.indicator_source == "OANDA_CANDLES" and status_client is not None:
            if time.time() - last_indicator_refresh >= settings_local.indicator_refresh_seconds:
                try:
                    wti_candles = status_client.get_candles(
                        settings_local.instrument_wti,
                        settings_local.indicator_granularity,
                        settings_local.indicator_count,
                    )
                    brent_candles = status_client.get_candles(
                        settings_local.instrument_brent,
                        settings_local.indicator_granularity,
                        settings_local.indicator_count,
                    )
                    last_candle_error = None
                    if wti_candles:
                        last_candle_times[settings_local.instrument_wti] = _parse_oanda_time(wti_candles[-1].get("time"))
                    if brent_candles:
                        last_candle_times[settings_local.instrument_brent] = _parse_oanda_time(brent_candles[-1].get("time"))
                    indicators = _compute_candle_indicators(wti_candles, brent_candles, settings_local)
                    if indicators:
                        cached_indicators = indicators
                        engine_state.apply_external_indicators(cached_indicators, log=True)
                        last_indicator_refresh = time.time()
                        external_warning_logged = False
                except Exception as exc:  # noqa: BLE001
                    logger.error(
                        "External indicator refresh failed.",
                        extra={"event_code": "INDICATOR_FETCH_FAILED", "metadata": {"error": str(exc)}},
                    )
                    last_candle_error = str(exc)
                    last_indicator_refresh = time.time()
        elif settings_local.indicator_source == "OANDA_CANDLES" and not external_warning_logged:
            logger.warning(
                "External indicators unavailable; falling back to tick-based indicators.",
                extra={"event_code": "INDICATOR_FALLBACK"},
            )
            external_warning_logged = True
        poll_started = time.time()
        logger.debug(
            "Polling price feed.",
            extra={"event_code": "PRICE_FEED_POLL"},
        )
        try:
            now, wti, brent = price_feed.next()
        except Exception as exc:  # noqa: BLE001
            try:
                time.sleep(1)
                now, wti, brent = price_feed.next()
            except Exception as exc2:  # noqa: BLE001
                elapsed = time.time() - poll_started
                logger.error(
                    "Price feed update failed.",
                    extra={
                        "event_code": "PRICE_FEED_FAILED",
                        "metadata": {"error": str(exc2), "elapsed_seconds": round(elapsed, 3)},
                    },
                )
                time.sleep(settings.poll_seconds)
                continue
        elapsed = time.time() - poll_started
        logger.debug(
            "Price feed updated.",
            extra={"event_code": "PRICE_FEED_OK", "metadata": {"elapsed_seconds": round(elapsed, 3)}},
        )
        tick = PriceTick(timestamp=now, wti=wti, brent=brent)
        logger.debug(
            "Price tick.",
            extra={"event_code": "TICK", "metadata": {"wti": wti, "brent": brent}},
        )
        account = account_service.snapshot()
        news_blackout = news_service.in_blackout()
        block_reason = None
        if not market_open:
            block_reason = "MARKET_CLOSED"
        elif controls_state.get("trading_enabled") is False:
            block_reason = "TRADING_DISABLED"
        elif controls_state.get("pause_entries"):
            block_reason = "MANUAL_PAUSE"
        elif news_blackout:
            block_reason = "NEWS_BLACKOUT"
        can_trade = block_reason is None
        update_indicators = market_open
        if settings_local.indicator_source == "OANDA_CANDLES" and cached_indicators is not None:
            update_indicators = False
        state = engine_state.step(
            tick,
            account,
            can_trade,
            block_reason,
            news_blackout,
            update_indicators=update_indicators,
        )
        last_ladder_time = _sync_engine_orders(
            state,
            client,
            settings.dry_run,
            sent_entries,
            sent_exits,
            sent_resting,
            market_open,
            settings_local,
            controls_state,
            engine_state,
            pending_orders,
            last_ladder_time,
            ladder_cooldown_seconds,
            ladder_sent_prices,
        )
        state.trades_today = engine_state.trades_today
        state.buy_trades_today = engine_state.buy_trades_today
        state.sell_trades_today = engine_state.sell_trades_today
        candle_info: dict[str, str] = {}
        candle_age: dict[str, int] = {}
        if last_candle_times:
            now_utc = datetime.now(timezone.utc)
            for instrument, ts in last_candle_times.items():
                candle_info[instrument] = ts.isoformat()
                candle_age[instrument] = max(0, int((now_utc - ts).total_seconds()))
        merged_details = dict(market_details or {})
        if candle_info:
            merged_details["last_candles"] = candle_info
            merged_details["candle_age_seconds"] = candle_age
        if last_candle_error:
            merged_details["last_candle_error"] = last_candle_error
        _persist_state(state, controls_state, settings.dry_run, pending_orders, market_open, merged_details)
        last_state = state
        time.sleep(settings.poll_seconds)


if __name__ == "__main__":
    run()
