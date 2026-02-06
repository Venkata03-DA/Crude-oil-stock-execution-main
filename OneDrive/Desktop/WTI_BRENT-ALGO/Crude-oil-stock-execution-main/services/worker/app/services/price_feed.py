import random
from datetime import datetime, timezone
from typing import Tuple

from shared.trading import get_logger
from app.services.oanda_client import OandaClient


logger = get_logger("worker.price_feed")


class MockPriceFeed:
    def __init__(self, seed: int) -> None:
        self.random = random.Random(seed)
        self.wti = 75.0
        self.brent = 80.0

    def next(self) -> Tuple[datetime, float, float]:
        self.wti += self.random.uniform(-0.2, 0.2)
        self.brent += self.random.uniform(-0.2, 0.2)
        return datetime.now(timezone.utc), round(self.wti, 3), round(self.brent, 3)


class OandaPriceFeed:
    def __init__(self, client: OandaClient, wti: str, brent: str) -> None:
        self.client = client
        self.wti = wti
        self.brent = brent

    def next(self) -> Tuple[datetime, float, float]:
        prices = self.client.get_pricing([self.wti, self.brent])
        timestamp = datetime.now(timezone.utc)
        return timestamp, prices[self.wti], prices[self.brent]
