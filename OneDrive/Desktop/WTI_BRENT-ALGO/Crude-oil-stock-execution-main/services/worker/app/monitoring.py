from datetime import datetime, timezone

from app.db import SessionLocal
from app.models import EventRecord
from app.settings import settings


def record_oanda_api_call(path: str, method: str, status: int, elapsed: float) -> None:
    metadata = {
        "path": path,
        "method": method,
        "status": status,
        "elapsed_seconds": round(elapsed, 3),
    }
    session = SessionLocal()
    try:
        session.add(
            EventRecord(
                timestamp=datetime.utcnow(),
                event_type="OANDA_API_CALL",
                message="OANDA API request",
                metadata_json=metadata,
                mode=settings.data_mode,
            )
        )
        session.commit()
    finally:
        session.close()
