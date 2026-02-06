from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Optional


@dataclass
class PriceTick:
    timestamp: datetime
    wti: float
    brent: float

    @property
    def spread(self) -> float:
        return self.brent - self.wti


@dataclass
class Position:
    instrument: str
    side: str
    units: int
    entry_price: float
    opened_at: datetime
    trade_id: Optional[str] = None
    ticket_id: Optional[str] = None
    peak_price: Optional[float] = None
    trough_price: Optional[float] = None
    closed_at: Optional[datetime] = None
    close_price: Optional[float] = None
    pnl: Optional[float] = None
    exit_pending: bool = False

    def is_open(self) -> bool:
        return self.closed_at is None


@dataclass
class EntrySignal:
    instrument: str
    side: str
    units: int
    price: float
    gap: float
    timestamp: datetime


@dataclass
class ExitSignal:
    instrument: str
    side: str
    units: int
    entry_price: float
    timestamp: datetime
    opened_at: datetime
    trade_id: Optional[str] = None


@dataclass
class Event:
    timestamp: datetime
    event_type: str
    message: str
    metadata: dict = field(default_factory=dict)


@dataclass
class AccountSnapshot:
    balance: float
    nav: float
    equity: float
    margin_used: float
    revaluation_amount: float = 0.0
    standard_closeout_value: float = 0.0


@dataclass
class EngineState:
    timestamp: datetime
    status: str
    last_tick: Optional[PriceTick]
    positions: List[Position]
    events: List[Event]
    account: AccountSnapshot
    trades_today: int
    buy_trades_today: int
    sell_trades_today: int
    paused: bool
    shock: bool
    correlation: float
    atr_ratio: float
    news_blackout: bool
    entry_signals: List[EntrySignal] = field(default_factory=list)
    exit_signals: List[ExitSignal] = field(default_factory=list)
