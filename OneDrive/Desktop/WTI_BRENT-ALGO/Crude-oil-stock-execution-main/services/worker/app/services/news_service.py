import os
from datetime import datetime, timedelta, timezone

import requests

from shared.trading import get_logger


logger = get_logger("worker.news")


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


class NewsService:
    def __init__(self) -> None:
        self.api_key = _clean_env("NEWS_API_KEY") or ""
        self.provider = (_clean_env("NEWS_PROVIDER") or "newsapi").lower()
        self.blackout_minutes = _get_int("NEWS_BLACKOUT_MINUTES", 60)
        self.lookback_hours = _get_int("NEWS_LOOKBACK_HOURS", 12)
        self.query = (
            _clean_env("NEWS_QUERY")
            or "crude OR oil OR opec OR gulf oil OR brent OR brant OR wti"
        )
        self.language = _clean_env("NEWS_LANGUAGE") or "en"
        self.page_size = _get_int("NEWS_PAGE_SIZE", 20)
        self.cache_seconds = _get_int("NEWS_CACHE_SECONDS", 300)
        self._events: list[dict] = []
        self._last_fetch: datetime | None = None
        self._last_notice = None
        self._cooldown_until: datetime | None = None

    def _parse_time(self, raw: str | None) -> datetime | None:
        if not raw:
            return None
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        try:
            return datetime.fromisoformat(raw)
        except ValueError:
            return None

    def _should_refresh(self) -> bool:
        if self._last_fetch is None:
            return True
        if self._cooldown_until and datetime.now(timezone.utc) < self._cooldown_until:
            return False
        return datetime.now(timezone.utc) - self._last_fetch > timedelta(seconds=self.cache_seconds)

    def _refresh_news(self) -> None:
        if not self._should_refresh():
            return
        self._last_fetch = datetime.now(timezone.utc)
        self._events = []
        if not self.api_key:
            if self._last_notice is None or datetime.now(timezone.utc) - self._last_notice > timedelta(hours=1):
                logger.info(
                    "News API key not set; skipping blackout checks.",
                    extra={"event_code": "NEWS_NO_KEY"},
                )
                self._last_notice = datetime.now(timezone.utc)
            return
        if self.provider != "newsapi":
            if self._last_notice is None or datetime.now(timezone.utc) - self._last_notice > timedelta(hours=1):
                logger.info(
                    "Unsupported news provider; set NEWS_PROVIDER=newsapi.",
                    extra={"event_code": "NEWS_PROVIDER_UNSUPPORTED", "metadata": {"provider": self.provider}},
                )
                self._last_notice = datetime.now(timezone.utc)
            return
        now = datetime.now(timezone.utc)
        from_ts = now - timedelta(hours=self.lookback_hours)
        params = {
            "q": self.query,
            "from": from_ts.isoformat(timespec="seconds"),
            "sortBy": "publishedAt",
            "language": self.language,
            "pageSize": self.page_size,
            "searchIn": "title,description",
        }
        headers = {"X-Api-Key": self.api_key}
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
            if isinstance(exc, requests.HTTPError) and exc.response is not None:
                if exc.response.status_code == 429:
                    self._cooldown_until = datetime.now(timezone.utc) + timedelta(minutes=15)
            logger.error(
                "News API request failed.",
                extra={"event_code": "NEWS_FETCH_FAILED", "metadata": {"error": str(exc)}},
            )
            return
        if payload.get("status") != "ok":
            logger.error(
                "News API returned error.",
                extra={"event_code": "NEWS_FETCH_FAILED", "metadata": {"error": payload.get("message")}},
            )
            return
        for article in payload.get("articles", []):
            published_at = self._parse_time(article.get("publishedAt"))
            if published_at is None:
                continue
            self._events.append(
                {
                    "time": published_at,
                    "title": article.get("title") or "Untitled",
                }
            )

    def in_blackout(self) -> bool:
        self._refresh_news()
        if self.blackout_minutes <= 0:
            return False
        cutoff = datetime.now(timezone.utc) - timedelta(minutes=self.blackout_minutes)
        for event in self._events:
            event_time = event.get("time")
            if isinstance(event_time, datetime) and event_time >= cutoff:
                return True
        return False
