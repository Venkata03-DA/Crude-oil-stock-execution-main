from datetime import datetime, timezone, timedelta

from services.shared.trading import Settings, TradeEngine
from services.shared.trading.models import AccountSnapshot, Position, PriceTick


def make_tick(ts, wti, brent):
    return PriceTick(timestamp=ts, wti=wti, brent=brent)


def test_spread_pause_and_resume():
    settings = Settings()
    engine = TradeEngine(settings)
    account = AccountSnapshot(balance=10000, nav=10000, equity=10000, margin_used=0)
    now = datetime.now(timezone.utc)
    wide = make_tick(now, 70.0, 90.0)
    state = engine.step(wide, account, can_trade=True)
    assert state.paused is True

    normal = make_tick(now + timedelta(minutes=1), 70.0, 76.0)
    state = engine.step(normal, account, can_trade=True)
    assert state.paused is False


def test_entry_signal_does_not_increment_trades():
    settings = Settings()
    settings.startup_cooldown_seconds = 0
    engine = TradeEngine(settings)
    account = AccountSnapshot(balance=10000, nav=10000, equity=10000, margin_used=0)
    now = datetime.now(timezone.utc)
    tick = make_tick(now, 70.0, 76.0)
    state = engine.step(tick, account, can_trade=True)
    assert state.entry_signals
    assert state.trades_today == 0


def test_volatility_shock_blocks_new_entries():
    settings = Settings()
    settings.vol_shock_multiplier = 1.0
    engine = TradeEngine(settings)
    account = AccountSnapshot(balance=10000, nav=10000, equity=10000, margin_used=0)
    now = datetime.now(timezone.utc)
    base = make_tick(now, 70.0, 76.0)
    engine.step(base, account, can_trade=True)
    spike = make_tick(now + timedelta(minutes=1), 90.0, 110.0)
    state = engine.step(spike, account, can_trade=True)
    assert state.shock is True


def test_exposure_limit_blocks_entries():
    settings = Settings()
    settings.startup_cooldown_seconds = 0
    settings.max_combined_exposure_pct = 0.2
    engine = TradeEngine(settings)
    now = datetime.now(timezone.utc)
    engine.positions.append(
        Position(
            instrument=settings.instrument_wti,
            side="BUY",
            units=50,
            entry_price=70.0,
            opened_at=now,
        )
    )
    account = AccountSnapshot(
        balance=10000,
        nav=10000,
        equity=10000,
        margin_used=0,
        revaluation_amount=1000,
        standard_closeout_value=0,
    )
    tick = make_tick(now, 70.0, 76.0)
    state = engine.step(tick, account, can_trade=True)
    assert state.entry_signals == []


def test_trailing_exit_triggers_on_pullback():
    settings = Settings()
    settings.startup_cooldown_seconds = 0
    settings.trailing_exit_gap = 0.3
    engine = TradeEngine(settings)
    now = datetime.now(timezone.utc)
    engine.positions.append(
        Position(
            instrument=settings.instrument_wti,
            side="BUY",
            units=8,
            entry_price=65.0,
            opened_at=now,
        )
    )
    account = AccountSnapshot(
        balance=10000,
        nav=10000,
        equity=10000,
        margin_used=0,
        revaluation_amount=0,
        standard_closeout_value=0,
    )
    state = engine.step(make_tick(now, 68.89, 76.0), account, can_trade=True)
    assert not state.exit_signals
    state = engine.step(make_tick(now + timedelta(minutes=1), 68.5, 76.0), account, can_trade=True)
    assert state.exit_signals
