# -*- coding: utf-8 -*-
"""
trading/analytics/trade_tracker.py
=====================================

TradeTracker — empareja fills del OMS en TradeRecords completos.

Responsabilidad única (SRP)
---------------------------
Recibe fills (Order) del OMS via callback on_fill.
Empareja BUY + SELL del mismo símbolo → TradeRecord cerrado.
No calcula métricas — eso es PerformanceEngine.

Integración con OMS
-------------------
    tracker = TradeTracker(exchange="bybit", portfolio=portfolio)
    oms = OMS(
        risk_manager = ...,
        executor     = ...,
        portfolio    = portfolio,
        on_fill      = tracker.on_fill,   # ← callback
    )

SSOT (ARCH-001/010)
-------------------
- TradeTracker NO mantiene su propio estado de posiciones.
- open_positions property → vista del PortfolioService (SSOT).
- Al cerrar (SELL), consulta position.avg_entry / entry_at del portfolio.

SafeOps
-------
- Thread-safe: _closed bajo _lock.
- on_fill nunca lanza — errores son logueados y descartados.

Persistencia e idempotencia (SQLite)
------------------------------------
- settlements_seen(event_id TEXT PRIMARY KEY) persiste la liquidación.
- INSERT OR IGNORE + rowcount==1 decide si el evento es nuevo.
- El efecto en memoria solo se aplica tras commit exitoso de SQLite.
- En __init__ se hidrata _closed desde SQLite para recuperación tras reinicio.

Principios: SOLID · KISS · DRY · SafeOps
"""

from __future__ import annotations

import os
import sqlite3
import threading
from datetime import datetime
from typing import Any, Optional

from loguru import logger

from trading.domain.analytics.trade_record import TradeRecord
from trading.domain.models.order import Order, OrderSide
from trading.domain.models.settlement import FeeStatus, Settlement

_DEFAULT_DB_PATH = "./data/trade_tracker.db"
_SQLITE_TIMEOUT_S = 5.0


def _row_to_trade(row: sqlite3.Row) -> TradeRecord:
    return TradeRecord(
        trade_id=str(row["trade_id"]),
        symbol=str(row["symbol"]),
        exchange=str(row["exchange"]),
        timeframe=str(row["timeframe"]),
        size_pct=float(row["size_pct"]),
        entry_at=datetime.fromisoformat(str(row["entry_at"])),
        exit_at=datetime.fromisoformat(str(row["exit_at"])),
        duration_s=float(row["duration_s"]),
        closed_qty=float(row["closed_qty"]),
        avg_entry_price=float(row["avg_entry_price"]),
        exit_price=float(row["exit_price"]),
        gross_realized_usd=float(row["gross_realized_usd"]),
        net_realized_usd=None if row["net_realized_usd"] is None else float(row["net_realized_usd"]),
        fee_amount_usd=None if row["fee_amount_usd"] is None else float(row["fee_amount_usd"]),
        fee_status=FeeStatus(str(row["fee_status"])),
    )


class TradeTracker:
    """
    Empareja fills BUY + SELL en TradeRecords cerrados.

    Parameters
    ----------
    exchange : str — exchange de origen (para enriquecer TradeRecord).
    portfolio : Any — referencia al portfolio (SSOT de posiciones abiertas).
    db_path : Optional[str] — ruta explícita al archivo SQLite de idempotencia.
    """

    def __init__(
        self,
        exchange: str = "bybit",
        portfolio: Any = None,
        db_path: Optional[str] = None,
        mode: str = "",
    ) -> None:
        self._exchange = exchange
        self._portfolio = portfolio
        self._lock = threading.Lock()
        self._db_path = (
            db_path
            or os.getenv("TRADE_TRACKER_DB")
            or (f"./data/trade_tracker_{mode}.db" if mode else _DEFAULT_DB_PATH)
        )
        parent = os.path.dirname(os.path.abspath(self._db_path))
        os.makedirs(parent, exist_ok=True)

        with sqlite3.connect(self._db_path, timeout=_SQLITE_TIMEOUT_S) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout = 5000")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS settlements_seen ("
                "event_id TEXT PRIMARY KEY, "
                "trade_id TEXT NOT NULL, "
                "symbol TEXT NOT NULL, "
                "exchange TEXT NOT NULL, "
                "timeframe TEXT NOT NULL, "
                "size_pct REAL NOT NULL, "
                "entry_at TEXT NOT NULL, "
                "exit_at TEXT NOT NULL, "
                "duration_s REAL NOT NULL, "
                "closed_qty REAL NOT NULL, "
                "avg_entry_price REAL NOT NULL, "
                "exit_price REAL NOT NULL, "
                "gross_realized_usd REAL NOT NULL, "
                "net_realized_usd REAL, "
                "fee_amount_usd REAL, "
                "fee_status TEXT NOT NULL)"
            )
            rows = conn.execute("SELECT * FROM settlements_seen ORDER BY rowid ASC").fetchall()

        self._closed: list[TradeRecord] = [_row_to_trade(r) for r in rows]
        self._log = logger.bind(component="TradeTracker")

    # ------------------------------------------------------------------
    # OMS callback
    # ------------------------------------------------------------------

    def on_fill(self, order: Order) -> None:
        """Callback para OMS.on_fill. SafeOps: nunca lanza."""
        try:
            self._process_fill(order)
        except Exception as exc:
            self._log.error("on_fill error | error={}", exc)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    @property
    def closed_trades(self) -> list[TradeRecord]:
        """Copia del historial de trades cerrados."""
        with self._lock:
            return list(self._closed)

    @property
    def open_positions(self) -> dict[str, Any]:
        """Posiciones abiertas — vista del PortfolioService (SSOT)."""
        if self._portfolio is None:
            return {}
        return {p.symbol: p for p in self._portfolio.snapshot().positions}

    @property
    def trade_count(self) -> int:
        with self._lock:
            return len(self._closed)

    def last_trade(self) -> Optional[TradeRecord]:
        with self._lock:
            return self._closed[-1] if self._closed else None

    def summary(self) -> dict[str, Any]:
        """Estado observable. SafeOps: nunca lanza."""
        try:
            with self._lock:
                closed_n = len(self._closed)
            open_pos = self.open_positions
            return {
                "closed_trades": closed_n,
                "open_positions": len(open_pos),
                "open_symbols": list(open_pos.keys()),
            }
        except Exception:
            return {"closed_trades": 0, "open_positions": 0, "open_symbols": []}

    def has_settlement(self, event_id: str) -> bool:
        with sqlite3.connect(self._db_path, timeout=_SQLITE_TIMEOUT_S) as conn:
            query = "SELECT 1 FROM settlements_seen WHERE event_id = ?"
            return conn.execute(query, (event_id,)).fetchone() is not None

    def record_settlement(
        self,
        settlement: Settlement,
        *,
        exchange: str,
        timeframe: str,
        size_pct: float,
        entry_at: datetime,
        exit_at: Optional[datetime] = None,
        trade_id: str = "",
        event_id: Optional[str] = None,
    ) -> Optional[TradeRecord]:
        """Registra un cierre desde el Settlement canónico de forma idempotente.

        La inserción en ``settlements_seen`` (PK ``event_id``) y el efecto en
        memoria están coordinados: ``_closed`` solo se actualiza tras commit
        exitoso de la transacción SQLite y únicamente cuando la fila fue
        insertada (``cursor.rowcount == 1``). La fila persiste la totalidad
        de los valores financieros para reconstruirlos tras reinicio.

        Returns
        -------
        TradeRecord nuevo registrado, o None si es duplicado / falla SQLite.
        """
        try:
            trade = TradeRecord.from_settlement(
                settlement,
                trade_id=trade_id or settlement.order_id,
                exchange=exchange,
                timeframe=timeframe,
                size_pct=size_pct,
                entry_at=entry_at,
                exit_at=exit_at,
            )
        except Exception as exc:
            self._log.error("record_settlement error | symbol={} error={}", settlement.symbol, exc)
            return None

        dedupe_key = event_id or trade.trade_id
        try:
            with sqlite3.connect(self._db_path, timeout=_SQLITE_TIMEOUT_S) as conn:
                conn.execute("PRAGMA busy_timeout = 5000")
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO settlements_seen ("
                    "event_id, trade_id, symbol, exchange, timeframe, size_pct, "
                    "entry_at, exit_at, duration_s, closed_qty, avg_entry_price, "
                    "exit_price, gross_realized_usd, net_realized_usd, fee_amount_usd, fee_status"
                    ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        dedupe_key,
                        trade.trade_id,
                        trade.symbol,
                        trade.exchange,
                        trade.timeframe,
                        trade.size_pct,
                        trade.entry_at.isoformat(),
                        trade.exit_at.isoformat(),
                        trade.duration_s,
                        trade.closed_qty,
                        trade.avg_entry_price,
                        trade.exit_price,
                        trade.gross_realized_usd,
                        trade.net_realized_usd,
                        trade.fee_amount_usd,
                        trade.fee_status.value,
                    ),
                )
                inserted = cursor.rowcount == 1
        except sqlite3.Error as exc:
            self._log.error("SQLite persistence error | event_id={} error={}", dedupe_key, exc)
            raise

        # Context manager ya confirmó (commit) o abortó (rollback) al salir.
        if not inserted:
            self._log.info("Trade duplicado ignorado (break livelock) | event_id={}", dedupe_key)
            return None

        self._append_trade(trade)
        return trade

    # ------------------------------------------------------------------
    # Private
    # ------------------------------------------------------------------

    def _process_fill(self, order: Order) -> None:
        if order.side == OrderSide.BUY:
            return
        elif order.side == OrderSide.SELL:
            self._register_close(order)

    def _register_close(self, order: Order) -> None:
        """Empareja SELL con BUY abierto (vía portfolio, SSOT) → TradeRecord."""
        position = None
        if self._portfolio is not None:
            positions = self._portfolio.snapshot().positions
            position = next((p for p in positions if p.symbol == order.symbol), None)

        if position is None:
            self._log.warning(
                "SELL sin BUY correspondiente | {} {} — ignorado",
                order.symbol,
                order.order_id,
            )
            return

        assert position.avg_entry is not None and position.avg_entry > 0
        assert order.fill_price is not None
        assert position.entry_at is not None

        settlement: Optional[Settlement] = getattr(order, "settlement", None)
        if settlement is not None:
            self.record_settlement(
                settlement,
                exchange=self._exchange,
                timeframe=order.signal.timeframe,
                size_pct=position.size_pct,
                entry_at=position.entry_at,
                exit_at=order.fill_timestamp,
                trade_id=position.order_id,
                event_id=getattr(order, "order_id", None),
            )
            return

        self._log.warning("TradeTracker: settlement None — cálculo legacy")
        closed_qty = order.filled_qty or position.quantity or 1.0
        fees = order.fees or 0.0
        entry_notional = position.avg_entry * position.quantity if position.quantity else None
        trade = TradeRecord.close(
            trade_id=position.order_id,
            symbol=order.symbol,
            exchange=self._exchange,
            timeframe=order.signal.timeframe,
            entry_price=position.avg_entry,
            exit_price=order.fill_price,
            size_pct=position.size_pct,
            entry_at=position.entry_at,
            exit_at=order.fill_timestamp,
            fees=fees,
            entry_notional=entry_notional,
            closed_qty=closed_qty,
        )
        # En ruta legacy no hay settlement/event_id de red; se deduplica por trade_id.
        dedupe_key = order.order_id
        try:
            with sqlite3.connect(self._db_path, timeout=_SQLITE_TIMEOUT_S) as conn:
                conn.execute("PRAGMA busy_timeout = 5000")
                cursor = conn.execute(
                    "INSERT OR IGNORE INTO settlements_seen ("
                    "event_id, trade_id, symbol, exchange, timeframe, size_pct, "
                    "entry_at, exit_at, duration_s, closed_qty, avg_entry_price, "
                    "exit_price, gross_realized_usd, net_realized_usd, fee_amount_usd, fee_status"
                    ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        dedupe_key,
                        trade.trade_id,
                        trade.symbol,
                        trade.exchange,
                        trade.timeframe,
                        trade.size_pct,
                        trade.entry_at.isoformat(),
                        trade.exit_at.isoformat(),
                        trade.duration_s,
                        trade.closed_qty,
                        trade.avg_entry_price,
                        trade.exit_price,
                        trade.gross_realized_usd,
                        trade.net_realized_usd,
                        trade.fee_amount_usd,
                        trade.fee_status.value,
                    ),
                )
                inserted = cursor.rowcount == 1
        except sqlite3.Error as exc:
            self._log.error("SQLite persistence error | event_id={} error={}", dedupe_key, exc)
            return
        if not inserted:
            self._log.info("Trade duplicado ignorado | event_id={}", dedupe_key)
            return
        self._append_trade(trade)

    def _append_trade(self, trade: TradeRecord) -> None:
        with self._lock:
            self._closed.append(trade)
        net_pnl = trade.net_pnl_pct
        self._log.info(
            "Trade cerrado | {} pnl={:+.2%} net={} entry={:.4f} exit={:.4f} dur={:.0f}s",
            trade.trade_id,
            trade.pnl_pct,
            "n/a" if net_pnl is None else f"{net_pnl:+.2%}",
            trade.entry_price,
            trade.exit_price,
            trade.duration_s,
        )
