import os
import time
from requests import RequestException

from shared.trading import AccountSnapshot, get_logger
from app.services.oanda_client import OandaClient


logger = get_logger("worker.account")


class MockAccountService:
    def __init__(self) -> None:
        self.balance = 10000.0
        self.margin_used = 0.0

    def snapshot(self) -> AccountSnapshot:
        nav = self.balance
        return AccountSnapshot(
            balance=self.balance,
            nav=nav,
            equity=nav,
            margin_used=self.margin_used,
            revaluation_amount=0.0,
            standard_closeout_value=0.0,
        )


class OandaAccountService:
    def __init__(self, client: OandaClient) -> None:
        self.client = client
        self.last_snapshot = AccountSnapshot(
            balance=0.0,
            nav=0.0,
            equity=0.0,
            margin_used=0.0,
            revaluation_amount=0.0,
            standard_closeout_value=0.0,
        )
        cache_secs = os.getenv("ACCOUNT_SUMMARY_POLL_SECONDS")
        try:
            self.summary_cache_seconds = float(cache_secs) if cache_secs else 5.0
        except ValueError:
            logger.warning("Invalid ACCOUNT_SUMMARY_POLL_SECONDS; falling back to 5.0s.")
            self.summary_cache_seconds = 5.0
        self._last_summary_time = 0.0
        self._last_summary_raw: dict = {}

    def snapshot(self) -> AccountSnapshot:
        now = time.time()
        if self._last_summary_raw and (now - self._last_summary_time) < self.summary_cache_seconds:
            summary = self._last_summary_raw
        else:
            summary = self._fetch_summary_with_retry()
            self._last_summary_raw = summary
            self._last_summary_time = now
        nav = float(summary.get("NAV", 0.0))
        balance = float(summary.get("balance", 0.0))
        margin_used = float(summary.get("marginUsed", 0.0))
        revaluation_amount = balance
        standard_closeout_value = float(summary.get("marginCloseoutPositionValue", 0.0))
        self.last_snapshot = AccountSnapshot(
            balance=balance,
            nav=nav,
            equity=nav,
            margin_used=margin_used,
            revaluation_amount=revaluation_amount,
            standard_closeout_value=standard_closeout_value,
        )
        return self.last_snapshot

    def _fetch_summary_with_retry(self) -> dict:
        max_attempts = 3
        backoff = 1.0
        for attempt in range(1, max_attempts + 1):
            try:
                return self.client.get_account_summary()
            except RequestException as exc:
                response = getattr(exc, "response", None)
                status = response.status_code if response is not None else None
                event_code = "ACCOUNT_SNAPSHOT_RATE_LIMIT" if status == 429 else "ACCOUNT_SNAPSHOT_RETRY"
                logger.warning(
                    "Account snapshot failed; retrying.",
                    extra={
                        "event_code": event_code,
                        "metadata": {
                            "attempt": attempt,
                            "max_attempts": max_attempts,
                            "error": str(exc),
                            "status": status,
                            "remaining": response.headers.get("X-RateLimit-Remaining") if response is not None else None,
                            "reset": response.headers.get("X-RateLimit-Reset") if response is not None else None,
                        },
                    },
                )
                if attempt == max_attempts:
                    logger.error(
                        "Account snapshot failed after retries; reusing previous snapshot.",
                        extra={"event_code": "ACCOUNT_SNAPSHOT_FAILED"},
                    )
                    return self._last_summary_raw or {}
                time.sleep(backoff)
                backoff = min(backoff * 2, 5.0)
        return self._last_summary_raw or {}
