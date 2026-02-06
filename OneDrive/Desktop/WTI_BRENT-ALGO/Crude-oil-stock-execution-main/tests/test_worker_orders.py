import os
import sys
from pathlib import Path
from datetime import datetime, timezone

os.environ["DATABASE_URL"] = "sqlite+pysqlite:///:memory:"

root_dir = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root_dir / "services"))
sys.path.insert(0, str(root_dir / "services" / "worker"))

for module_name in list(sys.modules):
    if module_name == "app" or module_name.startswith("app."):
        del sys.modules[module_name]

from services.worker.app import runner
from services.shared.trading import Settings, TradeEngine
from services.shared.trading.models import EntrySignal, ExitSignal, Position


def test_build_entry_order_limit_and_gap():
    now = datetime.now(timezone.utc)
    buy_signal = EntrySignal(
        instrument="WTICO_USD",
        side="BUY",
        units=8,
        price=70.0,
        gap=0.5,
        timestamp=now,
    )
    order = runner._build_entry_order(buy_signal)
    assert order["order_type"] == "LIMIT"
    assert order["price"] == 69.5

    sell_signal = EntrySignal(
        instrument="BCO_USD",
        side="SELL",
        units=8,
        price=80.0,
        gap=1.0,
        timestamp=now,
    )
    order = runner._build_entry_order(sell_signal)
    assert order["order_type"] == "LIMIT"
    assert order["price"] == 81.0


def test_build_exit_order_market():
    signal = ExitSignal(
        instrument="WTICO_USD",
        side="BUY",
        units=8,
        entry_price=70.0,
        timestamp=datetime.now(timezone.utc),
        opened_at=datetime.now(timezone.utc),
    )
    order = runner._build_exit_order(signal)
    assert order["order_type"] == "MARKET"
    assert order["reduce_only"] is True


def test_filled_entry_increments_counters():
    settings = Settings()
    engine = TradeEngine(settings)
    response = {"orderFillTransaction": {"price": "70.0"}}
    runner._apply_fill_to_engine(engine, settings.instrument_wti, 8, response)
    assert engine.trades_today == 1
    assert engine.buy_trades_today == 1
    assert len(engine.positions) == 1


def test_limit_order_cap_blocks_submission():
    settings = Settings()
    settings.max_limit_orders = 1
    engine = TradeEngine(settings)
    order = {
        "instrument": settings.instrument_wti,
        "units": 8,
        "order_type": "LIMIT",
        "price": 70.0,
    }
    pending_orders = [{"type": "LIMIT"}]
    assert runner._can_submit_order(order, engine, settings, {}, pending_orders) is False
