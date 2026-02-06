import logging
import os
from dataclasses import dataclass


logger = logging.getLogger(__name__)


def _clean_env(name: str) -> str | None:
    raw = os.getenv(name)
    if raw is None:
        return None
    value = raw.split("#", 1)[0].strip()
    return value


def _get_env(name: str, default: str) -> str:
    value = _clean_env(name)
    return value if value is not None and value != "" else default


def _get_float(name: str, default: float) -> float:
    value = _clean_env(name)
    if value is None or value == "":
        return default
    try:
        return float(value)
    except ValueError:
        logger.warning("Invalid float for %s; using default.", name)
        return default


def _get_int(name: str, default: int) -> int:
    value = _clean_env(name)
    if value is None or value == "":
        return default
    try:
        return int(value)
    except ValueError:
        logger.warning("Invalid int for %s; using default.", name)
        return default


def _get_bool(name: str, default: bool) -> bool:
    value = _clean_env(name)
    if value is None or value == "":
        return default
    lowered = value.lower()
    if lowered in ("1", "true", "yes", "on"):
        return True
    if lowered in ("0", "false", "no", "off"):
        return False
    logger.warning("Invalid bool for %s; using default.", name)
    return default


@dataclass
class Settings:
    instrument_wti: str = _get_env("INSTRUMENT_WTI", "WTICO_USD")
    instrument_brent: str = _get_env("INSTRUMENT_BRENT", "BCO_USD")
    default_units: int = _get_int("DEFAULT_UNITS", 8)
    min_wti_gap: float = _get_float("MIN_WTI_GAP", 0.50)
    min_brent_gap: float = _get_float("MIN_BRENT_GAP", 1.00)
    grid_levels_max: int = _get_int("GRID_LEVELS_MAX", 5)
    max_open_positions: int = _get_int("MAX_OPEN_POSITIONS", 50)
    max_limit_orders: int = _get_int("MAX_LIMIT_ORDERS", 7)
    max_trades_per_day: int = _get_int("MAX_TRADES_PER_DAY", 8)
    max_trades_per_side: int = _get_int("MAX_TRADES_PER_SIDE", 5)
    min_time_between_trades_min: int = _get_int("MIN_TIME_BETWEEN_TRADES_MIN", 10)
    spread_pause_threshold: float = _get_float("SPREAD_PAUSE_THRESHOLD", 12.0)
    spread_resume_low: float = _get_float("SPREAD_RESUME_LOW", 5.0)
    spread_resume_high: float = _get_float("SPREAD_RESUME_HIGH", 8.0)
    correlation_min: float = _get_float("CORRELATION_MIN", 0.8)
    profit_per_barrel: float = _get_float("PROFIT_PER_BARREL", 1.0)
    min_profit_total: float = _get_float("MIN_PROFIT_TOTAL", 5.0)
    trailing_exit_gap: float = _get_float("TRAILING_EXIT_GAP", 0.30)
    max_combined_exposure_pct: float = _get_float("MAX_COMBINED_EXPOSURE_PCT", 0.20)
    vol_atr_multiplier: float = _get_float("VOL_ATR_MULTIPLIER", 2.5)
    vol_shock_multiplier: float = _get_float("VOL_SHOCK_MULTIPLIER", 3.0)
    vol_lookback_days: int = _get_int("VOL_LOOKBACK_DAYS", 30)
    startup_cooldown_seconds: int = _get_int("STARTUP_COOLDOWN_SECONDS", 60)
    indicator_source: str = _get_env("INDICATOR_SOURCE", "OANDA_CANDLES").upper()
    indicator_granularity: str = _get_env("INDICATOR_GRANULARITY", "H1").upper()
    indicator_count: int = _get_int("INDICATOR_COUNT", 200)
    indicator_refresh_seconds: int = _get_int("INDICATOR_REFRESH_SECONDS", 60)
    indicator_correlation_lookback: int = _get_int("INDICATOR_CORRELATION_LOOKBACK", 20)
    reval_buy_min: float = _get_float("REVAL_BUY_MIN", 8.0)
    reval_sell_min: float = _get_float("REVAL_SELL_MIN", 8.0)
    reval_net_min: float = _get_float("REVAL_NET_MIN", 10.0)
    news_blackout_minutes: int = _get_int("NEWS_BLACKOUT_MINUTES", 60)
    session_mode: str = _get_env("SESSION_MODE", "auto")
    warm_start_ticks: int = _get_int("WARM_START_TICKS", 200)
    long_instrument: str = _get_env("PAIR_LONG_INSTRUMENT", "WTI")
    short_instrument: str = _get_env("PAIR_SHORT_INSTRUMENT", "BRENT")
    entry_block_log_cooldown_seconds: int = _get_int("ENTRY_BLOCK_LOG_COOLDOWN_SECONDS", 120)
    off_market_poll_seconds: int = _get_int("OFF_MARKET_POLL_SECONDS", 60)

    def as_public(self) -> dict:
        return {
            "instrument_wti": self.instrument_wti,
            "instrument_brent": self.instrument_brent,
            "default_units": self.default_units,
            "min_wti_gap": self.min_wti_gap,
            "min_brent_gap": self.min_brent_gap,
            "grid_levels_max": self.grid_levels_max,
            "max_open_positions": self.max_open_positions,
            "max_limit_orders": self.max_limit_orders,
            "max_trades_per_day": self.max_trades_per_day,
            "max_trades_per_side": self.max_trades_per_side,
            "min_time_between_trades_min": self.min_time_between_trades_min,
            "spread_pause_threshold": self.spread_pause_threshold,
            "spread_resume_low": self.spread_resume_low,
            "spread_resume_high": self.spread_resume_high,
            "correlation_min": self.correlation_min,
            "profit_per_barrel": self.profit_per_barrel,
            "min_profit_total": self.min_profit_total,
            "trailing_exit_gap": self.trailing_exit_gap,
            "max_combined_exposure_pct": self.max_combined_exposure_pct,
            "vol_atr_multiplier": self.vol_atr_multiplier,
            "vol_shock_multiplier": self.vol_shock_multiplier,
            "vol_lookback_days": self.vol_lookback_days,
            "startup_cooldown_seconds": self.startup_cooldown_seconds,
            "indicator_source": self.indicator_source,
            "indicator_granularity": self.indicator_granularity,
            "indicator_count": self.indicator_count,
            "indicator_refresh_seconds": self.indicator_refresh_seconds,
            "indicator_correlation_lookback": self.indicator_correlation_lookback,
            "reval_buy_min": self.reval_buy_min,
            "reval_sell_min": self.reval_sell_min,
            "reval_net_min": self.reval_net_min,
            "news_blackout_minutes": self.news_blackout_minutes,
            "session_mode": self.session_mode,
            "warm_start_ticks": self.warm_start_ticks,
            "long_instrument": self.long_instrument,
            "short_instrument": self.short_instrument,
            "entry_block_log_cooldown_seconds": self.entry_block_log_cooldown_seconds,
            "off_market_poll_seconds": self.off_market_poll_seconds,
        }
