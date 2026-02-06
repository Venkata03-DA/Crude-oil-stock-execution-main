from collections import deque
from typing import Deque, Optional


class EMA:
    def __init__(self, period: int) -> None:
        self.period = period
        self.multiplier = 2 / (period + 1)
        self.value: Optional[float] = None

    def update(self, price: float) -> float:
        if self.value is None:
            self.value = price
        else:
            self.value = (price - self.value) * self.multiplier + self.value
        return self.value


class RSI:
    def __init__(self, period: int = 14) -> None:
        self.period = period
        self.gains: Deque[float] = deque(maxlen=period)
        self.losses: Deque[float] = deque(maxlen=period)
        self.prev_price: Optional[float] = None
        self.value: Optional[float] = None

    def update(self, price: float) -> float:
        if self.prev_price is None:
            self.prev_price = price
            self.value = 50.0
            return self.value
        change = price - self.prev_price
        self.prev_price = price
        self.gains.append(max(change, 0.0))
        self.losses.append(abs(min(change, 0.0)))
        if len(self.gains) < self.period:
            self.value = 50.0
            return self.value
        avg_gain = sum(self.gains) / self.period
        avg_loss = sum(self.losses) / self.period
        if avg_loss == 0:
            self.value = 100.0
        else:
            rs = avg_gain / avg_loss
            self.value = 100 - (100 / (1 + rs))
        return self.value


class ATR:
    def __init__(self, period: int = 14) -> None:
        self.period = period
        self.tr_values: Deque[float] = deque(maxlen=period)
        self.prev_close: Optional[float] = None
        self.value: Optional[float] = None

    def update(self, high: float, low: float, close: float) -> float:
        if self.prev_close is None:
            tr = high - low
        else:
            tr = max(high - low, abs(high - self.prev_close), abs(low - self.prev_close))
        self.prev_close = close
        self.tr_values.append(tr)
        if len(self.tr_values) < self.period:
            self.value = tr
        else:
            self.value = sum(self.tr_values) / self.period
        return self.value
