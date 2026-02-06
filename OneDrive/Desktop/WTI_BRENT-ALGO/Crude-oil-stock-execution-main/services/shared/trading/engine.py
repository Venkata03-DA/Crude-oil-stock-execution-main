from collections import deque
from datetime import datetime, timedelta, timezone
import os
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from typing import Deque, Dict, List, Optional, Tuple

from .config import Settings
from .logging import get_logger
from .indicators import ATR
from .models import AccountSnapshot, EngineState, EntrySignal, ExitSignal, Event, Position, PriceTick


class TradeEngine:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.logger = get_logger("engine")
        self.positions: List[Position] = []
        self.events: Deque[Event] = deque(maxlen=200)
        self.last_tick: Optional[PriceTick] = None
        self.last_trade_time: Optional[datetime] = None
        self.trades_today = 0
        self.buy_trades_today = 0
        self.sell_trades_today = 0
        self.paused = False
        self.shock = False
        self.start_time = datetime.now(timezone.utc)
        self.startup_blocked = False
        self.daily_anchor: Optional[datetime] = None
        self.last_entry_price: Dict[str, float] = {}
        self.last_block_reason: Optional[str] = None
        self.last_reval_block_state: Optional[Tuple[bool, bool, bool]] = None
        self.reval_blocked = False
        self.exit_block_reasons: Dict[str, str] = {}
        self.last_exit_block_global: Optional[str] = None
        self._entry_block_last_log: Dict[tuple[str, str, str], datetime] = {}

        self.atr_short = ATR(14)
        self.atr_long = ATR(30)

        self.returns_wti: Deque[float] = deque(maxlen=20)
        self.returns_brent: Deque[float] = deque(maxlen=20)
        self.correlation = 1.0
        self.atr_ratio = 1.0
        self._rollover_tz = self._resolve_rollover_tz()
        self.last_oanda_tx_id: Optional[int] = None

    def _resolve_rollover_tz(self) -> timezone:
        tz_name = (os.getenv("SESSION_TIMEZONE") or os.getenv("TZ") or "UTC").strip()
        try:
            return ZoneInfo(tz_name)
        except ZoneInfoNotFoundError:
            return timezone.utc

    def step(
        self,
        tick: PriceTick,
        account: AccountSnapshot,
        can_trade: bool,
        block_reason: Optional[str] = None,
        news_blackout: bool = False,
        update_indicators: bool = True,
    ) -> EngineState:
        entry_signals: List[EntrySignal] = []
        exit_signals: List[ExitSignal] = []
        self._roll_day(tick.timestamp)
        prev_tick = self.last_tick
        self.last_tick = tick
        if update_indicators:
            self._update_indicators(tick, prev_tick, log=True)
            self._update_correlation()
        self._update_spread_state(tick.spread, log=True)

        if not can_trade:
            reason = block_reason or "TRADING_BLOCKED"
            if reason != self.last_block_reason:
                messages = {
                    "MARKET_CLOSED": "Market closed, trading blocked.",
                    "TRADING_DISABLED": "Trading disabled by control.",
                    "MANUAL_PAUSE": "Trading paused by control.",
                    "NEWS_BLACKOUT": "Trading blocked by news blackout.",
                    "PENDING_ORDERS": "Pending orders detected, trading blocked.",
                }
                self._log(reason, messages.get(reason, "Trading blocked by guardrails."))
                self.last_block_reason = reason
            open_positions = sum(1 for p in self.positions if p.is_open())
            if open_positions:
                self._log_exit_block_global(
                    reason,
                    {"open_positions": open_positions},
                )
        else:
            self.last_block_reason = None
            self.last_exit_block_global = None
            self._evaluate_trades(tick, account, entry_signals, exit_signals)

        return EngineState(
            timestamp=tick.timestamp,
            status="PAUSED" if (self.paused or self.reval_blocked) else "ACTIVE",
            last_tick=tick,
            positions=list(self.positions),
            events=list(self.events),
            account=account,
            trades_today=self.trades_today,
            buy_trades_today=self.buy_trades_today,
            sell_trades_today=self.sell_trades_today,
            paused=self.paused or self.reval_blocked,
            shock=self.shock,
            correlation=self.correlation,
            atr_ratio=self.atr_ratio,
            news_blackout=news_blackout,
            entry_signals=entry_signals,
            exit_signals=exit_signals,
        )

    def _roll_day(self, now: datetime) -> None:
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        local_now = now.astimezone(self._rollover_tz)
        if self.daily_anchor is None:
            self.daily_anchor = now
            return
        anchor = self.daily_anchor
        if anchor.tzinfo is None:
            anchor = anchor.replace(tzinfo=timezone.utc)
        local_anchor = anchor.astimezone(self._rollover_tz)
        if local_now.date() != local_anchor.date():
            self.trades_today = 0
            self.buy_trades_today = 0
            self.sell_trades_today = 0
            self.daily_anchor = now

    def _update_indicators(
        self,
        tick: PriceTick,
        prev_tick: Optional[PriceTick],
        log: bool = True,
    ) -> None:
        if prev_tick is not None:
            wti_ret = tick.wti - prev_tick.wti
            brent_ret = tick.brent - prev_tick.brent
            self.returns_wti.append(wti_ret)
            self.returns_brent.append(brent_ret)

        high = max(tick.wti, tick.brent)
        low = min(tick.wti, tick.brent)
        short_atr = self.atr_short.update(high, low, tick.wti)
        long_atr = self.atr_long.update(high, low, tick.wti)

        if prev_tick is None:
            current_range = abs(tick.brent - tick.wti)
        else:
            current_range = max(
                abs(tick.brent - tick.wti),
                abs(tick.wti - prev_tick.wti),
                abs(tick.brent - prev_tick.brent),
            )
        baseline = long_atr if long_atr else current_range
        range_ratio = 1.0 if baseline == 0 else current_range / baseline
        atr_ratio = 1.0 if long_atr == 0 else short_atr / long_atr
        self.atr_ratio = max(atr_ratio, range_ratio)
        if self.atr_ratio >= self.settings.vol_shock_multiplier:
            self.shock = True
        elif self.atr_ratio < self.settings.vol_atr_multiplier:
            self.shock = False

        if log:
            self._log(
                "INDICATORS",
                "Updated indicators.",
                {
                    "atr_ratio": self.atr_ratio,
                },
            )

    def _update_correlation(self) -> None:
        if self.last_tick is None:
            return
        if len(self.returns_wti) < 2:
            self.correlation = 1.0
            return
        if len(self.returns_wti) < 5:
            self.correlation = 1.0
            return
        wti_mean = sum(self.returns_wti) / len(self.returns_wti)
        brent_mean = sum(self.returns_brent) / len(self.returns_brent)
        cov = sum(
            (a - wti_mean) * (b - brent_mean)
            for a, b in zip(self.returns_wti, self.returns_brent)
        )
        wti_var = sum((a - wti_mean) ** 2 for a in self.returns_wti)
        brent_var = sum((b - brent_mean) ** 2 for b in self.returns_brent)
        if wti_var == 0 or brent_var == 0:
            self.correlation = 1.0
        else:
            self.correlation = cov / (wti_var**0.5 * brent_var**0.5)

    def apply_external_indicators(self, payload: dict, log: bool = True) -> None:
        atr_ratio = payload.get("atr_ratio")
        correlation = payload.get("correlation")

        if atr_ratio is not None:
            self.atr_ratio = atr_ratio
            if self.atr_ratio >= self.settings.vol_shock_multiplier:
                self.shock = True
            elif self.atr_ratio < self.settings.vol_atr_multiplier:
                self.shock = False
        if correlation is not None:
            self.correlation = correlation

        if log:
            self._log(
                "INDICATORS",
                "Updated indicators.",
                {
                    "atr_ratio": self.atr_ratio,
                    "source": payload.get("source", "external"),
                },
            )

    def _update_spread_state(self, spread: float, log: bool = True) -> None:
        if spread > self.settings.spread_pause_threshold:
            self.paused = True
            if log:
                self._log("SPREAD_PAUSE", "Spread too wide, pausing entries.", {"spread": spread})
        elif self.paused and self.settings.spread_resume_low <= spread <= self.settings.spread_resume_high:
            self.paused = False
            if log:
                self._log("SPREAD_RESUME", "Spread normalized, resuming entries.", {"spread": spread})

    def warm_start(self, ticks: List[PriceTick]) -> None:
        for tick in ticks:
            prev_tick = self.last_tick
            self.last_tick = tick
            self._update_indicators(tick, prev_tick, log=False)
            self._update_correlation()
            self._update_spread_state(tick.spread, log=False)

    def _evaluate_trades(
        self,
        tick: PriceTick,
        account: AccountSnapshot,
        entry_signals: List[EntrySignal],
        exit_signals: List[ExitSignal],
    ) -> None:
        if self.settings.startup_cooldown_seconds > 0:
            elapsed = (tick.timestamp - self.start_time).total_seconds()
            if elapsed < self.settings.startup_cooldown_seconds:
                if not self.startup_blocked:
                    self._log(
                        "STARTUP_COOLDOWN",
                        "Startup cooldown active, delaying entries.",
                        {"seconds": self.settings.startup_cooldown_seconds},
                    )
                    self.startup_blocked = True
                return
            self.startup_blocked = False
        self._attempt_exits(tick, exit_signals)
        reval_guard = self._revaluation_guard(account)
        if reval_guard["block_all"]:
            self.reval_blocked = True
            return
        self.reval_blocked = False
        need_buy = 0 if reval_guard["block_buy"] else 1
        need_sell = 0 if reval_guard["block_sell"] else 1
        if not self._can_open_new_trade(account, tick.timestamp, need_buy=need_buy, need_sell=need_sell):
            return
        if self.shock:
            self._log("VOL_SHOCK", "Volatility shock detected, block new trades.")
            return
        if self.atr_ratio >= self.settings.vol_atr_multiplier:
            self._log("VOLATILITY_HIGH", "Volatility above threshold, block new trades.")
            return
        if self.correlation < self.settings.correlation_min:
            self._log(
                "CORRELATION_LOW",
                "Correlation below threshold, block new trades.",
                {"correlation": self.correlation, "min": self.settings.correlation_min},
            )
            return
        if self.paused:
            return

        spacing_wti = self.settings.min_wti_gap
        spacing_brent = self.settings.min_brent_gap

        long_inst = self.settings.instrument_wti if self.settings.long_instrument == "WTI" else self.settings.instrument_brent
        short_inst = self.settings.instrument_brent if self.settings.short_instrument == "BRENT" else self.settings.instrument_wti
        prices = {
            self.settings.instrument_wti: tick.wti,
            self.settings.instrument_brent: tick.brent,
        }

        if not reval_guard["block_buy"]:
            self._signal_entry(
                long_inst,
                "BUY",
                prices[long_inst],
                spacing_wti,
                tick.timestamp,
                entry_signals,
            )
        if not reval_guard["block_sell"]:
            self._signal_entry(
                short_inst,
                "SELL",
                prices[short_inst],
                spacing_brent,
                tick.timestamp,
                entry_signals,
            )

    def _revaluation_guard(self, account: AccountSnapshot) -> dict:
        reval = account.revaluation_amount
        closeout = account.standard_closeout_value
        if reval is None or closeout is None:
            return {"block_buy": False, "block_sell": False, "block_all": False}
        diff = reval - closeout
        buy_count = 0
        sell_count = 0
        for position in self.positions:
            if not position.is_open():
                continue
            if position.side == "BUY":
                buy_count += 1
            elif position.side == "SELL":
                sell_count += 1
        net_count = abs(buy_count - sell_count)

        def ratio(divisor: int) -> Optional[float]:
            if divisor <= 0:
                return None
            return diff / divisor

        buy_ratio = ratio(buy_count)
        sell_ratio = ratio(sell_count)
        net_ratio = ratio(net_count)
        block_all_net = net_ratio is not None and net_ratio < self.settings.reval_net_min
        block_buy = buy_ratio is not None and buy_ratio < self.settings.reval_buy_min
        block_sell = sell_ratio is not None and sell_ratio < self.settings.reval_sell_min
        block_all_sides = block_buy and block_sell
        block_all = block_all_net or block_all_sides
        if block_all:
            block_buy = True
            block_sell = True

        block_state = (block_buy, block_sell, block_all)
        if block_state != self.last_reval_block_state:
            self.last_reval_block_state = block_state
            if block_all_net:
                self._log(
                    "REVAL_NET_BLOCK",
                    "Account revaluation below net safety threshold, blocking buy/sell entries.",
                    {
                        "revaluation_amount": reval,
                        "standard_closeout_value": closeout,
                        "net_ratio": net_ratio,
                        "net_min": self.settings.reval_net_min,
                    },
                )
            elif block_all_sides:
                self._log(
                    "REVAL_SIDE_BLOCK",
                    "Account revaluation below buy/sell safety thresholds, blocking entries.",
                    {
                        "revaluation_amount": reval,
                        "standard_closeout_value": closeout,
                        "buy_ratio": buy_ratio,
                        "sell_ratio": sell_ratio,
                        "buy_min": self.settings.reval_buy_min,
                        "sell_min": self.settings.reval_sell_min,
                    },
                )
            elif block_buy:
                self._log(
                    "REVAL_BUY_BLOCK",
                    "Account revaluation below buy safety threshold, blocking buy entries.",
                    {
                        "revaluation_amount": reval,
                        "standard_closeout_value": closeout,
                        "buy_ratio": buy_ratio,
                        "buy_min": self.settings.reval_buy_min,
                    },
                )
            elif block_sell:
                self._log(
                    "REVAL_SELL_BLOCK",
                    "Account revaluation below sell safety threshold, blocking sell entries.",
                    {
                        "revaluation_amount": reval,
                        "standard_closeout_value": closeout,
                        "sell_ratio": sell_ratio,
                        "sell_min": self.settings.reval_sell_min,
                    },
                )
            else:
                self._log("REVAL_CLEAR", "Account revaluation back within thresholds, trading resumes.")

        return {"block_buy": block_buy, "block_sell": block_sell, "block_all": block_all}

    def _signal_entry(
        self,
        instrument: str,
        side: str,
        price: float,
        gap: float,
        now: datetime,
        entry_signals: List[EntrySignal],
    ) -> None:
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        open_positions = [p for p in self.positions if p.instrument == instrument and p.is_open()]
        if self.settings.grid_levels_max > 0 and len(open_positions) >= self.settings.grid_levels_max:
            self._log_entry_blocked(
                "Entry blocked: grid levels max reached.",
                {"instrument": instrument, "side": side, "open_levels": len(open_positions)},
                now,
            )
            return
        if self.settings.max_open_positions > 0 and len([p for p in self.positions if p.is_open()]) >= self.settings.max_open_positions:
            self._log_entry_blocked(
                "Entry blocked: max open positions reached.",
                {"instrument": instrument, "side": side, "max_open_positions": self.settings.max_open_positions},
                now,
            )
            return
        if open_positions:
            nearest = min(abs(price - p.entry_price) for p in open_positions)
            if nearest < gap:
                self._log_entry_blocked(
                    "Entry blocked: price within gap of open position.",
                    {"instrument": instrument, "side": side, "price": price, "gap": gap, "nearest": nearest},
                    now,
                )
                return
        else:
            last_entry = self.last_entry_price.get(instrument)
            if last_entry is not None and abs(price - last_entry) < gap:
                self._log_entry_blocked(
                    "Entry blocked: price within gap of last entry.",
                    {"instrument": instrument, "side": side, "price": price, "gap": gap, "last_entry": last_entry},
                    now,
                )
                return

        signal = EntrySignal(
            instrument=instrument,
            side=side,
            units=self.settings.default_units,
            price=price,
            gap=gap,
            timestamp=now,
        )
        entry_signals.append(signal)

    def _log_entry_blocked(self, message: str, metadata: dict, now: datetime) -> None:
        instrument = metadata.get("instrument") or "UNKNOWN"
        side = metadata.get("side") or "UNKNOWN"
        key = (instrument, side, message)
        last_logged = self._entry_block_last_log.get(key)
        cooldown = max(0, int(self.settings.entry_block_log_cooldown_seconds))
        if last_logged and (now - last_logged).total_seconds() < cooldown:
            return
        self._entry_block_last_log[key] = now
        self._log("ENTRY_BLOCKED", message, metadata)

    def _attempt_exits(self, tick: PriceTick, exit_signals: List[ExitSignal]) -> None:
        for position in list(self.positions):
            if not position.is_open():
                self._clear_exit_block(position)
                continue
            if position.exit_pending:
                continue
            price = tick.wti if position.instrument == self.settings.instrument_wti else tick.brent
            pnl = self._calculate_pnl(position, price)
            self._log(
                "EXIT_EVAL",
                f"Evaluating exit for {position.side} {position.instrument}.",
                {
                    "trade_id": position.trade_id,
                    "ticket": position.ticket_id,
                    "instrument": position.instrument,
                    "side": position.side,
                    "units": position.units,
                    "entry_price": position.entry_price,
                    "price": price,
                    "pnl": pnl,
                    "peak_price": position.peak_price,
                    "trough_price": position.trough_price,
                    "trail_gap": self.settings.trailing_exit_gap,
                    "min_profit_total": self.settings.min_profit_total,
                },
            )
            trailing_gap = self.settings.trailing_exit_gap
            if trailing_gap <= 0:
                self._log_exit_block(
                    position,
                    "TRAILING_DISABLED",
                    {"price": price, "entry_price": position.entry_price},
                )
                continue

            if position.side == "BUY":
                if position.peak_price is None or price > position.peak_price:
                    position.peak_price = price
                peak = position.peak_price if position.peak_price is not None else price
                pullback = peak - price
                if pullback < trailing_gap:
                    self._log_exit_block(
                        position,
                        "PEAK_NOT_REVERSED",
                        {
                            "price": price,
                            "entry_price": position.entry_price,
                            "peak_price": peak,
                            "pullback": pullback,
                            "trail_gap": trailing_gap,
                        },
                    )
                    continue
            else:
                if position.trough_price is None or price < position.trough_price:
                    position.trough_price = price
                trough = position.trough_price if position.trough_price is not None else price
                pullback = price - trough
                if pullback < trailing_gap:
                    self._log_exit_block(
                        position,
                        "TROUGH_NOT_REVERSED",
                        {
                            "price": price,
                            "entry_price": position.entry_price,
                            "trough_price": trough,
                            "pullback": pullback,
                            "trail_gap": trailing_gap,
                        },
                    )
                    continue

            if pnl < self.settings.min_profit_total:
                self._log_exit_block(
                    position,
                    "PROFIT_BELOW_MIN",
                    {
                        "pnl": pnl,
                        "min_profit_total": self.settings.min_profit_total,
                        "price": price,
                        "entry_price": position.entry_price,
                    },
                )
                continue

            self._signal_exit(position, tick.timestamp, exit_signals)

    def _close_position(self, position: Position, price: float, pnl: float, now: datetime) -> None:
        position.closed_at = now
        position.close_price = price
        position.pnl = pnl
        position.exit_pending = False
        self._clear_exit_block(position)
        self._log(
            "EXIT",
            f"Closed {position.side} {position.instrument} @ {price}",
            {"pnl": pnl},
        )

    def _signal_exit(
        self,
        position: Position,
        now: datetime,
        exit_signals: List[ExitSignal],
    ) -> None:
        if position.exit_pending:
            return
        position.exit_pending = True
        exit_signals.append(
            ExitSignal(
                instrument=position.instrument,
                side=position.side,
                units=position.units,
                entry_price=position.entry_price,
                timestamp=now,
                opened_at=position.opened_at,
                trade_id=position.trade_id,
            )
        )
        self._log(
            "EXIT_SIGNAL",
            f"Exit signal: {position.side} {position.instrument}",
            {"instrument": position.instrument, "side": position.side, "entry_price": position.entry_price},
        )

    def _exit_block_key(self, position: Position) -> str:
        return f"{position.instrument}:{position.side}:{position.opened_at.isoformat()}"

    def _clear_exit_block(self, position: Position) -> None:
        self.exit_block_reasons.pop(self._exit_block_key(position), None)

    def _log_exit_block(self, position: Position, reason: str, metadata: Optional[dict] = None) -> None:
        key = self._exit_block_key(position)
        if self.exit_block_reasons.get(key) == reason:
            return
        self.exit_block_reasons[key] = reason
        payload = {
            "instrument": position.instrument,
            "side": position.side,
            "reason": reason,
            "trade_id": position.trade_id,
            "ticket": position.ticket_id,
        }
        if metadata:
            payload.update(metadata)
        self._log("EXIT_BLOCKED", f"Exit blocked: {reason}.", payload)

    def _log_exit_block_global(self, reason: str, metadata: Optional[dict] = None) -> None:
        if self.last_exit_block_global == reason:
            return
        self.last_exit_block_global = reason
        payload = {"reason": reason}
        if metadata:
            payload.update(metadata)
        self._log("EXIT_BLOCKED", f"Exit blocked: {reason}.", payload)

    def _calculate_pnl(self, position: Position, price: float) -> float:
        direction = 1 if position.side == "BUY" else -1
        return (price - position.entry_price) * position.units * direction

    def _can_open_new_trade(
        self,
        account: AccountSnapshot,
        now: datetime,
        need_buy: int,
        need_sell: int,
    ) -> bool:
        if self.trades_today + need_buy + need_sell > self.settings.max_trades_per_day:
            self._log("TRADE_LIMIT", "Max trades per day reached.")
            return False
        if self.buy_trades_today + need_buy > self.settings.max_trades_per_side:
            self._log("SIDE_LIMIT", "Max buy trades per day reached.")
            return False
        if self.sell_trades_today + need_sell > self.settings.max_trades_per_side:
            self._log("SIDE_LIMIT", "Max sell trades per day reached.")
            return False
        if self.last_trade_time is not None:
            delta = now - self.last_trade_time
            if delta < timedelta(minutes=self.settings.min_time_between_trades_min):
                return False
        exposure, exposure_margin, exposure_notional = self._calculate_exposure_details(account)
        if exposure >= self.settings.max_combined_exposure_pct:
            self._log(
                "EXPOSURE_LIMIT",
                "Combined exposure above threshold.",
                {
                    "exposure": exposure,
                    "exposure_margin": exposure_margin,
                    "exposure_notional": exposure_notional,
                },
            )
            return False
        return True

    def _calculate_exposure(self, account: AccountSnapshot) -> float:
        exposure, _, _ = self._calculate_exposure_details(account)
        return exposure

    def _calculate_exposure_details(self, account: AccountSnapshot) -> tuple[float, float | None, float | None]:
        exposure_margin = None
        if account.equity > 0 and account.margin_used > 0:
            exposure_margin = account.margin_used / account.equity
        total_value = 0.0
        if self.last_tick is None:
            return (exposure_margin or 0.0, exposure_margin, None)
        for position in self.positions:
            if not position.is_open():
                continue
            price = self.last_tick.wti if position.instrument == self.settings.instrument_wti else self.last_tick.brent
            total_value += abs(price * position.units)
        if account.equity == 0:
            return (exposure_margin or 0.0, exposure_margin, None)
        exposure_notional = total_value / account.equity
        return (exposure_margin if exposure_margin is not None else exposure_notional, exposure_margin, exposure_notional)

    def _log(self, event_type: str, message: str, metadata: Optional[dict] = None) -> None:
        self.logger.info(
            message,
            extra={"event_code": event_type, "metadata": metadata or {}},
        )
        self.events.append(
            Event(
                timestamp=datetime.now(timezone.utc),
                event_type=event_type,
                message=message,
                metadata=metadata or {},
            )
        )
