import threading
from datetime import datetime, timedelta, timezone

from trading.analytics.trade_tracker import TradeTracker
from trading.domain.models.settlement import FeeStatus, Settlement


def _settlement(order_id="ord-1"):
    return Settlement.compute(
        order_id=order_id,
        symbol="BTC/USDT",
        closed_qty=1.5,
        avg_entry_price=50000.0,
        exit_price=51000.0,
        fee_amount_usd=2.0,
        fee_currency="USDT",
        fee_status=FeeStatus.KNOWN,
    )

def test_trade_tracker_idempotency():
    """Verifica que el mismo trade_id no se registre dos veces."""
    tracker = TradeTracker()
    entry = datetime.now(timezone.utc) - timedelta(minutes=5)
    
    # Primera llamada
    s1 = _settlement("ord-1")
    t1 = tracker.record_settlement(
        s1,
        exchange="bybit",
        timeframe="1m",
        size_pct=0.5,
        entry_at=entry,
    )
    
    # Segunda llamada con mismo trade_id
    t2 = tracker.record_settlement(
        s1,
        exchange="bybit",
        timeframe="1m",
        size_pct=0.5,
        entry_at=entry,
    )
    
    assert t1 is not None
    assert t2 is None
    assert tracker.trade_count == 1
    assert len(tracker.closed_trades) == 1

def test_trade_tracker_different_trades():
    """Verifica que diferentes trade_id se registren correctamente."""
    tracker = TradeTracker()
    entry = datetime.now(timezone.utc) - timedelta(minutes=5)
    
    tracker.record_settlement(_settlement("ord-1"), exchange="bybit", timeframe="1m", size_pct=0.5, entry_at=entry)
    tracker.record_settlement(_settlement("ord-2"), exchange="bybit", timeframe="1m", size_pct=0.5, entry_at=entry)
    
    assert tracker.trade_count == 2

def test_trade_tracker_concurrency():
    """Verifica el comportamiento ante llamadas concurrentes con el mismo ID."""
    tracker = TradeTracker()
    entry = datetime.now(timezone.utc) - timedelta(minutes=5)
    s = _settlement("ord-concurrent")
    
    results = []
    def record():
        res = tracker.record_settlement(s, exchange="bybit", timeframe="1m", size_pct=0.5, entry_at=entry)
        if res:
            results.append(res)
            
    threads = [threading.Thread(target=record) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    
    assert tracker.trade_count == 1
    assert len(results) == 1

def test_trade_tracker_exception_safety():
    """Verifica que fallos en la creación del trade no dejen rastro en _seen."""
    tracker = TradeTracker()
    
    # Forzamos fallo pasando algo que no es Settlement pero que pase el chequeo inicial
    # O mejor, pasamos un entry_at inválido que lance excepción en TradeRecord.from_settlement
    # según el código original.
    
    trade_id = "ord-fail"
    s = _settlement(trade_id)
    
    # Primera llamada falla en la creación del TradeRecord
    res = tracker.record_settlement(
        s,
        exchange="bybit",
        timeframe="1m",
        size_pct=0.5,
        entry_at="not-a-date", # type: ignore
        trade_id=trade_id
    )
    
    assert res is None
    assert tracker.trade_count == 0
    
    # Segunda llamada con datos correctos para el mismo ID debería funcionar
    # porque la anterior falló ANTES de registrar en _seen (si lo pusimos así)
    # Reviso mi código: _seen.add se hace en _append_trade, que se llama DESPUÉS de from_settlement.
    
    res2 = tracker.record_settlement(
        s,
        exchange="bybit",
        timeframe="1m",
        size_pct=0.5,
        entry_at=datetime.now(timezone.utc),
        trade_id=trade_id
    )
    
    assert res2 is not None
    assert tracker.trade_count == 1
