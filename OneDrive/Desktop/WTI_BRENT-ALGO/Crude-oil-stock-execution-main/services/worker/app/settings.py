import logging
import os


logger = logging.getLogger(__name__)


def _clean_env(name: str) -> str | None:
    raw = os.getenv(name)
    if raw is None:
        return None
    return raw.split("#", 1)[0].strip()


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


def _get_mode(name: str, default: str) -> str:
    value = _clean_env(name)
    if value is None or value == "":
        return default
    lowered = value.lower()
    if lowered in ("demo", "live", "auto"):
        return lowered
    logger.warning("Invalid mode for %s; using default.", name)
    return default


def _has_live_credentials() -> bool:
    return bool(_clean_env("OANDA_LIVE_ACCOUNT_ID") and _clean_env("OANDA_LIVE_API_TOKEN"))


def _resolve_data_mode(raw_mode: str) -> str:
    mode = raw_mode.lower()
    if mode == "auto":
        return "live" if _has_live_credentials() else "demo"
    if mode == "live" and not _has_live_credentials():
        logger.warning("DATA_MODE=live but live credentials missing; falling back to demo.")
        return "demo"
    return "live" if mode == "live" else "demo"


class WorkerSettings:
    def __init__(self) -> None:
        self.database_url = _clean_env("DATABASE_URL") or "postgresql+psycopg2://trading:trading@db:5432/trading"
        self.api_url = _clean_env("API_URL") or "http://api:8000"
        self.poll_seconds = _get_int("ENGINE_POLL_SECONDS", 5)
        self.control_poll_seconds = _get_int("CONTROL_POLL_SECONDS", 5)
        self.off_market_poll_seconds = _get_int("OFF_MARKET_POLL_SECONDS", 60)
        self.dry_run = _get_bool("DRY_RUN", False)
        self.data_mode = _resolve_data_mode(_get_mode("DATA_MODE", "auto"))


settings = WorkerSettings()
