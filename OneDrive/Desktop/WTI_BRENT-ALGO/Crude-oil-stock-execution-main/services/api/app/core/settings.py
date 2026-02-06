import os


def _clean_env(name: str) -> str | None:
    raw = os.getenv(name)
    if raw is None:
        return None
    return raw.split("#", 1)[0].strip()


class ApiSettings:
    def __init__(self) -> None:
        self.database_url = _clean_env("DATABASE_URL") or "postgresql+psycopg2://trading:trading@db:5432/trading"


settings = ApiSettings()
