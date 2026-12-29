from __future__ import annotations

import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path

import pytest
from trading.analytics.trade_tracker import TradeTracker
from trading.domain.models.settlement import FeeStatus, Settlement

_ENTRY_AT = datetime(2026, 1, 1, 10, 0, tzinfo=timezone.utc)
_EXIT_AT = datetime(2026, 1, 1, 11, 0, tzinfo=timezone.utc)


def _make_settlement(exit_price: float = 51000.0) -> Settlement:
    return Settlement.compute(
        order_id="ORD-1",
        symbol="BTC/USDT",
        closed_qty=0.1,
        avg_entry_price=50000.0,
        exit_price=exit_price,
        fee_amount_usd=1.0,
        fee_currency="USD",
        fee_status=FeeStatus.KNOWN,
    )


def test_concurrent_same_event_id_single_winner(tmp_path: Path) -> None:
    db_file = str(tmp_path / "tracker.db")
    t1 = TradeTracker(db_path=db_file)
    t2 = TradeTracker(db_path=db_file)
    settlement = _make_settlement()
    barrier = threading.Barrier(2)
    results: list[object] = []
    lock = threading.Lock()

    def worker(tracker: TradeTracker) -> None:
        barrier.wait(timeout=5)
        res = tracker.record_settlement(
            settlement,
            exchange="bybit",
            timeframe="1h",
            size_pct=0.1,
            entry_at=_ENTRY_AT,
            exit_at=_EXIT_AT,
            trade_id="BUY-1",
            event_id="E-CONC-1",
        )
        with lock:
            results.append(res)

    th1 = threading.Thread(target=worker, args=(t1,))
    th2 = threading.Thread(target=worker, args=(t2,))
    th1.start()
    th2.start()
    th1.join(timeout=10)
    th2.join(timeout=10)

    winners = [r for r in results if r is not None]
    assert len(winners) == 1

    with sqlite3.connect(db_file) as conn:
        (persisted_count,) = conn.execute(
            "SELECT COUNT(*) FROM settlements_seen WHERE event_id = 'E-CONC-1'"
        ).fetchone()
    assert persisted_count == 1

    hydrated = TradeTracker(db_path=db_file)
    assert hydrated.trade_count == 1
    expected_gross = 0.1 * (51000.0 - 50000.0)
    assert sum(tr.gross_realized_usd for tr in hydrated.closed_trades) == pytest.approx(expected_gross)


def test_concurrent_different_event_ids_both_apply(tmp_path: Path) -> None:
    db_file = str(tmp_path / "tracker.db")
    t1 = TradeTracker(db_path=db_file)
    t2 = TradeTracker(db_path=db_file)
    barrier = threading.Barrier(2)

    def worker(tracker: TradeTracker, event_id: str, exit_price: float) -> None:
        barrier.wait(timeout=5)
        tracker.record_settlement(
            _make_settlement(exit_price=exit_price),
            exchange="bybit",
            timeframe="1h",
            size_pct=0.1,
            entry_at=_ENTRY_AT,
            exit_at=_EXIT_AT,
            trade_id="BUY-1",
            event_id=event_id,
        )

    th1 = threading.Thread(target=worker, args=(t1, "E-DIFF-1", 51000.0))
    th2 = threading.Thread(target=worker, args=(t2, "E-DIFF-2", 52000.0))
    th1.start()
    th2.start()
    th1.join(timeout=10)
    th2.join(timeout=10)

    hydrated = TradeTracker(db_path=db_file)
    assert hydrated.trade_count == 2
    with sqlite3.connect(db_file) as conn:
        (persisted_count,) = conn.execute("SELECT COUNT(*) FROM settlements_seen").fetchone()
    assert persisted_count == 2


def test_restart_hydrates_closed_from_sqlite(tmp_path: Path) -> None:
    db_file = str(tmp_path / "tracker.db")
    first = TradeTracker(db_path=db_file)
    s = _make_settlement(exit_price=51500.0)
    created = first.record_settlement(
        s,
        exchange="bybit",
        timeframe="1h",
        size_pct=0.1,
        entry_at=_ENTRY_AT,
        exit_at=_EXIT_AT,
        trade_id="BUY-1",
        event_id="E1",
    )
    assert created is not None
    expected_gross = created.gross_realized_usd
    del first

    second = TradeTracker(db_path=db_file)
    assert second.trade_count == 1
    assert second.last_trade() is not None
    assert second.last_trade().gross_realized_usd == pytest.approx(expected_gross)

    duplicate = second.record_settlement(
        s,
        exchange="bybit",
        timeframe="1h",
        size_pct=0.1,
        entry_at=_ENTRY_AT,
        exit_at=_EXIT_AT,
        trade_id="BUY-1",
        event_id="E1",
    )
    assert duplicate is None
    assert second.trade_count == 1
    assert second.last_trade().gross_realized_usd == pytest.approx(expected_gross)
