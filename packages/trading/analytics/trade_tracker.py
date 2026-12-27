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

Principios: SOLID · KISS · DRY · SafeOps
"""

from __future__ import annotations

import threading
import uuid
from datetime import datetime
from typing import Any, Optional

from loguru import logger

from trading.domain.analytics.trade_record import TradeRecord
from trading.domain.models.order import Order, OrderSide
from trading.domain.models.settlement import Settlement
from trading.ports.outbound.dedupe_store import DedupeStorePort


class TradeTracker:
    """
    Empareja fills BUY + SELL en TradeRecords cerrados.

    Parameters
    ----------
    exchange : str — exchange de origen (para enriquecer TradeRecord).
    """

    def __init__(
        self,
        exchange: str = "bybit",
        portfolio: Any = None,
        dedupe_store: DedupeStorePort | None = None,
    ) -> None:
        self._exchange = exchange
        self._portfolio = portfolio
        self._dedupe_store = dedupe_store
        self._lock = threading.Lock()

        # Historial de trades cerrados — append-only
        self._closed: list[TradeRecord] = []
        # Mapa de trade_id procesados para idempotencia
        self._seen: set[str] = set()

        self._log = logger.bind(component="TradeTracker")

    # ------------------------------------------------------------------
    # OMS callback
    # ------------------------------------------------------------------

    def on_fill(self, order: Order) -> None:
        """
        Callback para OMS.on_fill.
        Deduplicación atómica con DedupeStorePort (fail-closed).
        """
        if self._dedupe_store:
            # 1. Reclamación atómica
            token = str(uuid.uuid4())
            key = f"order:dedupe:{order.order_id}"

            try:
                # Usar ttl 30 días = 30 * 24 * 3600
                claimed = self._dedupe_store.try_claim(key, token, 2592000)
                if not claimed:
                    self._log.debug("duplicado ignorado o ya procesado | order_id={}", order.order_id)
                    return
            except Exception as exc:
                self._log.error("dedupe_store fallo al reclamar | order_id={} error={}", order.order_id, exc)
                raise  # Fail-closed: Propagar para que el OMS sepa del fallo

            try:
                self._process_fill(order)
                # Confirmar
                if not self._dedupe_store.confirm_processed(key, token, 2592000):
                    raise Exception("fallo al confirmar procesamiento")
            except Exception as exc:
                self._log.error("on_fill error | order_id={} error={}", order.order_id, exc)
                try:
                    self._dedupe_store.release_claim(key, token)
                except Exception as release_exc:
                    self._log.warning("release_claim failed | key={} error={}", key, release_exc)
                raise  # Propagar para que el OMS sepa del fallo
        else:
            self._process_fill(order)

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
        """
        Posiciones abiertas — vista del PortfolioService (SSOT).

        Clave: symbol. Valor: PositionSnapshot.
        """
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

    # ------------------------------------------------------------------
    # Private
    # ------------------------------------------------------------------

    def _process_fill(self, order: Order) -> None:
        if order.side == OrderSide.BUY:
            # Portfolio.open_position (via fill_sync) es el owner; aquí no se
            # mantiene espejo (ARCH-001/010).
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

        assert position.avg_entry is not None and position.avg_entry > 0, (
            "TradeRecord.close: position.avg_entry inválido"
        )
        assert order.fill_price is not None, "TradeRecord.close: exit order sin fill_price"
        assert position.entry_at is not None, "TradeRecord.close: position.entry_at ausente"

        # Costes (S1): usar fees del settlement si están disponibles.
        # Si fee_status es UNKNOWN, NO asumir zero (ADR-0026).
        settlement: Optional[Settlement] = getattr(order, "settlement", None)

        if settlement is not None:
            # Camino canónico (F3): el TradeRecord consume el settlement.
            # Toda la economía (closed_qty, WAC, exit, gross, net, fee_status)
            # proviene del settlement; aquí no se recalcula P&L.
            trade = TradeRecord.from_settlement(
                settlement,
                trade_id=position.order_id,
                exchange=self._exchange,
                timeframe=order.signal.timeframe,  # contexto del cierre
                size_pct=position.size_pct,
                entry_at=position.entry_at,
                exit_at=order.fill_timestamp,
            )
        else:
            # Modo defensivo legacy (sin settlement — no debería pasar en un
            # flujo F3 correcto, pero protegemos contra casos límite).
            self._log.warning(
                "TradeTracker: settlement None — cayendo en cálculo legacy "
                "(F3: settlement debería estar siempre presente)"
            )
            closed_qty = order.filled_qty or position.quantity or 1.0
            avg_entry_price = position.avg_entry
            exit_price = order.fill_price
            fees = order.fees or 0.0  # solo fees del exit (entry fees desconocidas aquí)
            entry_notional = position.avg_entry * position.quantity if position.quantity else None

            trade = TradeRecord.close(
                trade_id=position.order_id,
                symbol=order.symbol,
                exchange=self._exchange,
                timeframe=order.signal.timeframe,
                entry_price=avg_entry_price,
                exit_price=exit_price,
                size_pct=position.size_pct,
                entry_at=position.entry_at,
                exit_at=order.fill_timestamp,
                fees=fees,
                entry_notional=entry_notional,
                closed_qty=closed_qty,
            )

        with self._lock:
            self._closed.append(trade)

        self._log.info(
            "Trade cerrado | {} pnl={:+.2%} net={:+.2%} entry={:.4f} exit={:.4f} dur={:.0f}s",
            trade.trade_id,
            trade.pnl_pct,
            trade.net_pnl_pct,
            trade.entry_price,
            trade.exit_price,
            trade.duration_s,
        )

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
    ) -> Optional[TradeRecord]:
        """Registra un cierre desde el Settlement canónico (ruta Kafka).

        Única vía pública para consumidores externos (TradeTrackerConsumer):
        TradeRecord.from_settlement es el constructor canónico y aquí no se
        recalcula P&L. SafeOps: nunca lanza; devuelve None si no se registra.
        """
        # Deduplicación pre-vuelo: si ya conocemos este ID, no procesar.
        tid = trade_id or settlement.order_id
        if self._dedupe_store:
            key = f"trade:{tid}"
            try:
                if self._dedupe_store.get_raw(key) == "processed":
                    return None
            except Exception as exc:
                self._log.warning("fallo al consultar dedupe persistente | trade_id={} error={}", tid, exc)

        with self._lock:
            if any(t.trade_id == tid for t in self._closed):
                return None

        try:
            trade = TradeRecord.from_settlement(
                settlement,
                trade_id=tid,
                exchange=exchange,
                timeframe=timeframe,
                size_pct=size_pct,
                entry_at=entry_at,
                exit_at=exit_at,
            )
        except Exception as exc:
            self._log.error("record_settlement error | symbol={} error={}", settlement.symbol, exc)
            return None

        self._append_trade(trade)

        # _append_trade podría haberlo ignorado si se coló una carrera,
        # verificamos si el último es el que acabamos de intentar meter.
        with self._lock:
            if not self._closed or self._closed[-1].trade_id != trade.trade_id:
                return None

        return trade

    def _append_trade(self, trade: TradeRecord) -> None:
        with self._lock:
            if any(t.trade_id == trade.trade_id for t in self._closed):
                self._log.debug("duplicado ignorado | trade_id={}", trade.trade_id)
                return
            self._closed.append(trade)
        # ADR-0026: con fees UNKNOWN, net_pnl_pct es None — formatearlo con
        # {:+.2%} lanza TypeError y rompería el registro del trade en el log.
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
