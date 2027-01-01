# -*- coding: utf-8 -*-
"""
trading/execution/oms.py
=========================

OMS — Order Management System.

Responsabilidad única (SRP)
---------------------------
Gestionar el ciclo de vida completo de las órdenes:
  crear → validar riesgo → submit → fill/reject → notificar

No genera señales, no accede a exchanges directamente.

Ciclo correcto de posiciones (importante)
------------------------------------------
  _open_positions = posiciones HELD (abiertas y tenidas).
  submit()  → record_open() SOLO si BUY (abre la posición y la mantiene)
  _fill()   → record_close() SOLO si SELL (cierra la posición realizada)
  _reject() → no-op en Risk (BUY rechazado nunca llegó a _fill; Finding #1)
  request_cancel() → CANCELLING; resolve_cancel() con estado del exchange:
      CANCELLED → no-op en Risk (BUY CANCELLED nunca llegó a _fill; Finding #1)

S1 — integridad de P&L y fills reales
--------------------------------------
  - execute() retorna OrderResult (no bool): el OMS propaga el fill real del
    exchange (fill_price, filled_qty, fees) vía OrderState.
  - `_entry_positions` (symbol → (open_qty, avg_entry)) es la fuente de la
    entrada real como weighted average cost (ADR-0025/F4b): el P&L realizado
    del SELL se calcula contra ese avg (determinista, INV-04), no contra
    signal.price (criterio G — la vía paralela Order.pnl_pct fue eliminada) y
    no contra la última entrada (last-entry-wins eliminado).
  - record_close(pnl_pct) recibe el P&L real; el drawdown-halt del RiskManager
    se computa sobre él (criterio F). Un cierre parcial reduce la qty abierta
    preservando el avg; la posición se da por cerrada a qty = 0.

F1 — Execution Quantity / SELL sizing (ADR-0025/0026/0027)
-----------------------------------------------------------
  - La cantidad económica canónica es la de la posición (Position.quantity,
    SSOT en PortfolioService; `_entry_positions` es su espejo local para las
    órdenes que pasan por este OMS, alimentado por los mismos fills).
  - En submit(), un SELL deriva su cantidad REQUESTED de esa posición:
      target = signal.quantity (TARGET del productor) si lo hay, si no la
               cantidad abierta local (cierre completo);
      clamp  = min(target, cantidad abierta local) cuando la local es > 0
               (INV-08: NUNCA se pide más de lo disponible).
  - Si no hay cantidad económica disponible (ni local ni TARGET) el SELL se
    RECHAZA (return None, patrón existente de rechazo) — fail-closed, nunca
    se vende de una posición desconocida.
  - El TARGET de la señal solo lo produce el TradingEngine (stop-loss, leído
    del snapshot del portfolio — la SSOT); cuando el OMS no tiene espejo local
    (p. ej. tras un restart) confía en ese TARGET. Sin TARGET y sin local →
    rechazo.
  - Un fill parcial reduce la cantidad económica disponible (remaining en
    `_entry_positions` y en la posición del portfolio), así el siguiente SELL
    nunca vuelve a pedir la cantidad original (requested ≠ executed no
    contamina el sizing posterior).
  - fill_price UNKNOWN (exchange sin average): NO se sustituye por
    signal.price (INV-10, ADR-0026). La cantidad ejecutada SÍ se contabiliza
    (reduce la disponible); el P&L queda UNKNOWN y se loguea.

F2 — Risk basado en exposición económica real (ADR-0025/0026/0027)
------------------------------------------------------------------
  - El OMS alimenta el espejo económico de RiskManager con los mismos fills
    que su espejo local `_entry_positions` (record_position): la cantidad
    ejecutada real y el WAC. Así Risk representa la exposición económica real
    (qty × avg_entry), no signal.quantity/requested/size_pct.
  - Un cierre PARCIAL (remaining > 0) reduce la cantidad/exposición pero NO
    cierra la posición: el conteo de posiciones HELD de Risk solo decrementa
    en cierre completo (record_close(close_position=remaining <= 0)).
  - BUY con fill_price UNKNOWN: la cantidad ejecutada se registra en Risk con
    precio UNKNOWN (INV-F2-06: nunca exposición 0).
  - SELL sin entrada WAC (posición desconocida): se limpia el espejo de Risk
    y el conteo decrementa (máx. 0) — semántica held-position preservada.

SafeOps
-------
- Thread-safe con RLock (reentrante — fill puede llamarse desde submit).
- guard.should_stop() antes de cada submit.
- Errores de executor → orden REJECTED, no excepción al caller.
- transition(SUBMITTED) protegido con try/except.

Principios: SOLID · KISS · DRY · SafeOps
"""

from __future__ import annotations

import threading
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Callable, Optional, Protocol, runtime_checkable

from loguru import logger

from shared.contracts.boundaries import (
    ExecutionGuardPort,
    MarketDataViewPort,
    OrderEventPublisherPort,
    SignalProtocol,
)  # DIP — execution depende de abstraccion
from trading.application.freshness_enforcement import FreshnessBlockedError, FreshnessEnforcement
from trading.domain.models.order import Order, OrderSide, OrderStatus
from trading.domain.models.settlement import FeeStatus, Settlement
from trading.ports.outbound.transport import ExchangeOrderStatus as ExchangeStatus
from trading.ports.outbound.transport import OrderResult, OrderState, OrderTransport
from trading.risk.manager import RiskDecision, RiskManager

# ---------------------------------------------------------------------------
# Executor protocol
# ---------------------------------------------------------------------------


@runtime_checkable
class OrderExecutor(Protocol):
    """
    Contrato mínimo del executor de órdenes.

    PaperExecutor  → loguea sin tocar dinero real.
    LiveExecutor   → llama al exchange via CCXT.

    execute() retorna OrderResult (S1): expone el estado real del exchange
    (order_id, fill_price, filled_qty, fees) para que el OMS propague el
    fill real — antes devolvía bool y el OMS rellenaba con signal.price.
    """

    def execute(self, order: Order) -> OrderResult:
        """
        Ejecuta la orden y retorna el resultado con el estado del exchange.

        Returns
        -------
        OrderResult con accepted (bool) y, si procede, state (OrderState) con
        el fill confirmado. No lanza excepciones — errores se capturan
        internamente.
        """
        ...


# ---------------------------------------------------------------------------
# OMS
# ---------------------------------------------------------------------------


if TYPE_CHECKING:
    from portfolio.services.portfolio_service import PortfolioService


class OMS:
    """
    Order Management System.

    Parameters
    ----------
    risk_manager : RiskManager     — decide si la señal puede ejecutarse.
    executor     : OrderExecutor   — paper o live.
    portfolio    : PortfolioService — SSOT de posiciones.
    guard        : ExecutionGuardPort, optional — kill switch.
    on_fill      : callable, optional — callback(order) al fill.
    on_reject    : callable, optional — callback(order) al rechazo.
    freshness_enforcement : FreshnessEnforcement, optional — execution gate
                         pre-orden: resuelve la identidad del stream vía
                         catálogo, consulta freshness y bloquea (fail-closed)
                         si no puede certificarla.
                         ``None`` solo es contractual en PAPER (no hay stream
                         de mercado que certificar). En LIVE el startup gate
                         del Composition Root exige que esté presente: el
                         enforcement no se puede desactivar por configuración.
    """

    def __init__(
        self,
        risk_manager: RiskManager,
        executor: OrderExecutor,
        portfolio: "PortfolioService",
        exchange: str,
        guard: Optional[ExecutionGuardPort] = None,
        on_fill: Optional[Callable[[Order], None]] = None,
        on_reject: Optional[Callable[[Order], None]] = None,
        freshness_enforcement: Optional[FreshnessEnforcement] = None,
        market_data_view: Optional[MarketDataViewPort] = None,
        event_bus: Optional[OrderEventPublisherPort] = None,
    ) -> None:
        if risk_manager is None:
            raise ValueError("OMS: risk_manager es obligatorio")
        if executor is None:
            raise ValueError("OMS: executor es obligatorio")
        if portfolio is None:
            raise ValueError("OMS: portfolio es obligatorio (SSOT de posiciones)")

        self._risk = risk_manager
        self._executor = executor
        self._portfolio = portfolio
        self._exchange = exchange
        self._guard = guard
        self._on_fill = on_fill
        self._on_reject = on_reject
        self._freshness_enforcement = freshness_enforcement
        self._market_data_view = market_data_view
        self._event_bus = event_bus

        self._orders: dict[str, Order] = {}
        # ARCH-001/010: `_open` se deriva de `_orders` vía property (abajo).
        # symbol → (open_qty, avg_entry) — acumulador WAC de la entrada real
        # (ADR-0025/F4b). Sustituye a `_entry_prices` (last-entry-wins): la
        # entrada media de una posición multi-entry es el weighted average
        # cost, determinista (INV-04) y preservado en cierres parciales. El
        # P&L realizado del SELL se calcula contra este avg, no contra
        # signal.price ni contra la última entrada (criterio G).
        self._lock = threading.RLock()
        self._log = logger.bind(component="OMS")

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def submit(self, signal: SignalProtocol) -> Optional[Order]:
        """
        Procesa una señal: valida riesgo → crea orden → ejecuta.

        Returns
        -------
        Order  : si fue aceptada y enviada al executor.
        None   : si fue rechazada por riesgo o guard activo.
        """
        # Kill switch — usar propiedad pública stop_reason
        if self._guard is not None and self._guard.should_stop():
            self._log.warning(
                "submit bloqueado — guard activo | reason={}",
                self._guard.stop_reason,
            )
            return None

        # Execution gate — freshness pre-orden (INDEPENDIENTE del startup gate:
        # no asume que el Composition Root ya validó nada). Resuelve la identidad
        # del stream vía catálogo — nunca usa signal.symbol como stream_id (F-02)
        # — y bloquea si no puede certificar datos frescos: identidad
        # desconocida/ambigua, proveedor caído, snapshot de otro stream o stale.
        if self._freshness_enforcement is not None:
            try:
                self._freshness_enforcement.check(signal.symbol)
            except FreshnessBlockedError as exc:
                self._log.error(
                    "submit bloqueado — freshness | symbol={} reason={} stream_id={} detail={}",
                    signal.symbol,
                    exc.reason,
                    exc.stream_id or "-",
                    exc.detail or "-",
                )
                return None

        # B-MD-004: Validar market readiness vía MarketDataViewPort (C1)
        if self._market_data_view is not None:
            import time

            now_ms = int(time.time() * 1000)
            if not self._market_data_view.is_ready(exchange=self._exchange, symbol=signal.symbol, now_ms=now_ms):
                self._log.error(
                    "submit bloqueado — market data not ready | symbol={} exchange={}",
                    signal.symbol,
                    self._exchange,
                )
                return None

        # Validación de riesgo
        decision = self._risk.evaluate(signal)
        if decision.rejected:
            self._log.debug(
                "Señal rechazada por riesgo | symbol={} reason={}",
                signal.symbol,
                decision.reason,
            )
            return None

        # Crear orden
        raw_side = signal.direction
        if raw_side not in ("buy", "sell"):
            self._log.error(
                "submit: side inválido | symbol={} side={}",
                signal.symbol,
                raw_side,
            )
            return None

        # F1 (ADR-0025/0026/0027) — sizing de la orden de reducción/cierre.
        # Para una posición existente, la cantidad REQUESTED de un SELL se
        # deriva de la cantidad económica disponible (Position.quantity, SSOT;
        # `_entry_positions` es el espejo local), NUNCA de signal.quantity/
        # requested/size_pct cuando difieran. El TARGET de la señal solo lo
        # produce el TradingEngine (stop-loss, leído del snapshot del
        # portfolio). Clamp INV-08: nunca se pide más de lo disponible. Un
        # SELL sin cantidad (ni local ni TARGET) se rechaza — fail-closed.
        target_qty: Optional[float] = getattr(signal, "quantity", None)
        if raw_side == "sell":
            positions = self._portfolio.snapshot().positions
            existing = next((p for p in positions if p.symbol == signal.symbol), None)
            available = existing.quantity if existing is not None else 0.0
            if available > 0.0:
                target_qty = min(target_qty if target_qty is not None else available, available)
            if target_qty is None or target_qty <= 0.0:
                self._log.warning(
                    "SELL sin cantidad económica disponible — rechazado | symbol={} requested={}",
                    signal.symbol,
                    getattr(signal, "quantity", None),
                )
                return None

        order = Order(
            symbol=signal.symbol,
            side=OrderSide(raw_side),
            size_pct=decision.size_pct,
            signal=signal,  # type: ignore[arg-type]  # SignalProtocol satisface Signal estructuralmente
            quantity=target_qty,
        )

        with self._lock:
            self._orders[order.order_id] = order

        self._log.info(
            "Order created | {} {} {} size={:.1%}",
            order.order_id,
            order.side.value,
            order.symbol,
            order.size_pct,
        )

        # B-03: BUY abre posición HELD y la mantiene hasta SELL. SELL NO abre.
        # `_open_positions` = posiciones tenidas (capping max_open_positions).
        if order.side == OrderSide.BUY:
            self._risk.record_open()

        # Transición a SUBMITTED — protegida ante bugs de estado
        try:
            order.transition(OrderStatus.SUBMITTED)
        except ValueError as exc:
            self._log.error(
                "transition(SUBMITTED) falló | order={} error={}",
                order.order_id,
                exc,
            )
            self._reject(order, reason=f"state_error:{exc}", revert_open=True)
            return order

        # Enviar al executor
        try:
            result = self._executor.execute(order)
        except Exception as exc:
            self._log.error(
                "executor.execute falló | order={} error={}",
                order.order_id,
                exc,
            )
            result = OrderResult(accepted=False, reason=f"{type(exc).__name__}: {exc}")

        # Captura del ID real de exchange en cuanto esté disponible — incluso
        # si accepted=False (p.ej. reconciliación no confirmada): el executor
        # ya pudo haber creado la orden en el exchange. Sin esto,
        # manage_open_orders (ADR-0029 paso 5) no tiene ID sobre el que operar.
        if result.state is not None and result.state.order_id:
            order.exchange_order_id = result.state.order_id

        if result.accepted:
            if result.state is not None and result.state.status == ExchangeStatus.FILLED:
                self._fill(order, result.state)
                if self._event_bus:
                    try:
                        self._event_bus.publish("orders.filled", order)
                    except Exception as exc:
                        self._log.warning("OMS-Kafka: fallo publicación fill | order={} error={}", order.order_id, exc)
            elif result.state is not None and result.state.status == ExchangeStatus.PARTIALLY_FILLED:
                # Fill parcial: la orden NO se cierra. Permanece abierta y
                # acumula la cantidad ejecutada hasta su resolución terminal
                # (FILLED, o CANCELLED conservando lo ejecutado).
                self._apply_partial_fill(order, result.state)
        else:
            reason = result.reason or "executor_rejected"
            self._reject(order, reason=reason, revert_open=True)
            if self._event_bus:
                try:
                    self._event_bus.publish("orders.rejected", order)
                except Exception as exc:
                    self._log.warning("OMS-Kafka: fallo publicación reject | order={} error={}", order.order_id, exc)

        return order

    def request_cancel(self, order_id: str) -> bool:
        """
        Solicita la cancelación de una orden (ADR-0029, B-MD-008 paso 4).

        Transiciona SUBMITTED → CANCELLING (idempotente: no-op si la orden no
        existe, ya es terminal o ya está en CANCELLING). El estado final lo
        resuelve `resolve_cancel()` contra el estado real del exchange — NUNCA
        se decreta CANCELLED sin confirmación (fail-closed).

        Returns True si la orden quedó (o ya estaba) en CANCELLING.
        """
        with self._lock:
            order = self._orders.get(order_id)
            if order is None or order.is_terminal:
                return False
            if order.status == OrderStatus.CANCELLING:
                return True  # idempotente — ya en transición
            if order.status != OrderStatus.SUBMITTED:
                return False
            order.transition(OrderStatus.CANCELLING)
        self._log.info("Order CANCELLING requested | {}", order_id)
        return True

    def resolve_cancel(self, order_id: str, state: Optional[OrderState]) -> OrderStatus:
        """
        Resuelve la carrera CANCEL/FILL de una orden en CANCELLING (ADR-0029).

        Regla determinista: el fill SIEMPRE prevalece sobre el cancel.

        - state.status == FILLED   → aplica el flujo _fill existente (WAC,
          settlement, fill_sync, portfolio) → FILLED terminal.
        - state.status == PARTIALLY_FILLED → conserva la cantidad ejecutada
          acumulada y permanece CANCELLING (la orden sigue viva); el
          asentamiento económico se difiere a la resolución terminal.
        - state.status == CANCELLED → CANCELLED definitivo; si hubo fill
          parcial previo, asienta la cantidad ejecutada antes de cerrar.
        - state.status == REJECTED → REJECTED (cancel rechazado / not found
          concluyente).
        - state.status == ERROR / timeout / sin confirmación → permanece
          CANCELLING (fail-closed: no se da por cancelada ni llenada).

        Returns el estado resultante de la orden (domain status).
        """
        with self._lock:
            order = self._orders.get(order_id)
            if order is None:
                return OrderStatus.CANCELLED  # sin tracking local → no-op
        if order.status != OrderStatus.CANCELLING:
            return order.status  # ya resuelta o no transitoria — no-op

        if state is None or state.status == ExchangeStatus.ERROR:
            # Sin confirmación recuperable del exchange → permanece transitorio.
            self._log.warning(
                "cancel sin confirmación — permanece CANCELLING | {} error={}",
                order_id,
                state.error if state is not None else "sin estado",
            )
            return OrderStatus.CANCELLING

        if state.status == ExchangeStatus.FILLED:
            # El fill real prevalece — reutiliza OMS._fill (SSOT de asentamiento).
            self._fill(order, state)
            return OrderStatus.FILLED

        if state.status == ExchangeStatus.PARTIALLY_FILLED:
            # Fill parcial: NO se marca FILLED. Se conserva lo ejecutado y la
            # orden permanece CANCELLING hasta que el exchange confirme el
            # estado terminal (FILLED o CANCELLED).
            self._apply_partial_fill(order, state)
            return OrderStatus.CANCELLING

        if state.status == ExchangeStatus.REJECTED:
            # Cancel rechazado / orden no cancelable de forma concluyente.
            self._reject(order, reason=state.error or "cancel_rejected", revert_open=True)
            return OrderStatus.REJECTED

        if state.status == ExchangeStatus.CANCELLED:
            # Conserva lo ejecutado: un fill parcial no pasó por _fill, así
            # que su cantidad ejecutada se asienta ahora (posición/P&L) antes
            # de cerrar la orden como CANCELLED.
            self._book_partial_execution(order)
            with self._lock:
                order.transition(OrderStatus.CANCELLED)
            self._log.info("Order CANCELLED (confirmado) | {}", order_id)
            return OrderStatus.CANCELLED

        # Otros estados (SUBMITTED/open, REJECTED, ERROR, sin decisión) → permanece CANCELLING.
        self._log.warning(
            "cancel: estado exchange sin decisión final o rechazado — permanece CANCELLING | {} status={}",
            order_id,
            state.status.value,
        )
        return OrderStatus.CANCELLING

    # ------------------------------------------------------------------
    # State inspection
    # ------------------------------------------------------------------

    @property
    def open_orders(self) -> list[Order]:
        with self._lock:
            return [o for o in self._orders.values() if o.is_open]

    @property
    def all_orders(self) -> list[Order]:
        with self._lock:
            return list(self._orders.values())

    def get_order(self, order_id: str) -> Optional[Order]:
        return self._orders.get(order_id)

    def evaluate_signal(self, signal: SignalProtocol) -> RiskDecision:
        """
        Expone la validación de riesgo como API pública del OMS.

        Permite que TradingEngine valide señales sin acceder a
        self._risk directamente (Law of Demeter). El OMS es el punto
        de entrada correcto para cualquier interacción con el RiskManager.

        Returns
        -------
        RiskDecision con campos: rejected (bool), reason (str), size_pct (float).
        """
        return self._risk.evaluate(signal)

    def summary(self) -> dict[str, Any]:
        with self._lock:
            total = len(self._orders)
            open_ = len([o for o in self._orders.values() if o.is_open])
            filled = sum(1 for o in self._orders.values() if o.status == OrderStatus.FILLED)
            rejected = sum(1 for o in self._orders.values() if o.status == OrderStatus.REJECTED)
        return {
            "total": total,
            "open": open_,
            "filled": filled,
            "rejected": rejected,
            "risk": self._risk.state(),
        }

    # ------------------------------------------------------------------
    # Private
    # ------------------------------------------------------------------

    def _fill(self, order: Order, state: Optional[OrderState] = None) -> None:
        """Transiciona a FILLED con el fill real del exchange. record_open ya
        fue llamado en submit.

        Semántica held-position (ADR-0003/B-03): `risk._open_positions` cuenta
        posiciones TENIDAS. submit() abre solo si BUY. Aquí un SELL (cerrar la
        posición abierta por un BUY previo) hace record_close. Sin este cierre,
        el contador fuga y `max_open_positions` se agota tras el primer BUY→SELL.

        S1 — propagación del fill real: el precio/cantidad/costes provienen del
        OrderState devuelto por el executor (exchange), NO de signal.price.
        En paper, el state trae fill_price = signal.price (fill al precio de
        señal). El P&L realizado del SELL se calcula contra el weighted average
        cost del BUY que abrió la posición (portfolio.snapshot().positions, ADR-0025),
        no contra signal.price.

        F1 — fill_price UNKNOWN: si el executor no reporta el precio económico
        del fill, NO se sustituye por signal.price (INV-10, ADR-0026): el
        precio queda UNKNOWN y el WAC/P&L no se inventan. La cantidad
        ejecutada (filled_qty) SÍ se contabiliza: reduce la cantidad económica
        disponible (la invariante F1 es de cantidad). El P&L UNKNOWN se loguea
        y la contabilidad de cierre usa el patrón existente (record_close 0.0).

        Idempotente: si la orden ya está FILLED, no hace nada.
        """
        if order.status == OrderStatus.FILLED:
            return

        fill_price = state.fill_price if state is not None else None
        filled_qty = state.filled_qty if state is not None else None
        fees = state.fees if state is not None else None

        order.transition(
            OrderStatus.FILLED,
            fill_price=fill_price,
            filled_qty=filled_qty,
            fees=fees,
        )
        with self._lock:
            pass  # ARCH-001/010: _open ya no es almacén mutable

        self._apply_fill_accounting(
            order,
            fill_price=fill_price,
            filled_qty=filled_qty,
            fees=fees,
        )

        self._log.info(
            "Order FILLED | {} {} @ {} qty={} fees={}",
            order.order_id,
            order.symbol,
            order.fill_price,
            filled_qty,
            fees,
        )
        if self._on_fill:
            try:
                self._on_fill(order)
            except Exception as exc:
                self._log.warning("on_fill callback error | {}", exc)

    def _apply_fill_accounting(
        self,
        order: Order,
        *,
        fill_price: Optional[float],
        filled_qty: Optional[float],
        fees: Optional[float],
    ) -> None:
        """Asienta posición/WAC/P&L de una cantidad ejecutada real.

        Compartido por `_fill` (terminal FILLED) y `_book_partial_execution`
        (parcial + CANCELLED): la contabilidad económica es la misma, solo
        cambia el estado final de la orden.
        """
        if order.side == OrderSide.BUY:
            # ADR-0025/F4b — acumular WAC (qty, avg). La cantidad viene del
            # fill real (filled_qty). Si el executor no la reporta, no se
            # inventa: se loguea y no se acumula (INV-01). Igual con el
            # precio: sin fill_price no hay avg (INV-10), no se usa
            # signal.price.
            if filled_qty is not None and filled_qty > 0:
                positions = self._portfolio.snapshot().positions
                existing = next((p for p in positions if p.symbol == order.symbol), None)
                prev_qty = existing.quantity if existing is not None else 0.0
                prev_avg: float | None = existing.avg_entry if existing is not None else None
                if fill_price is None:
                    raise ValueError(
                        f"OMS: BUY fill sin fill_price — imposible calcular WAC para orden {order.order_id}"
                    )
                if fill_price > 0:
                    new_qty = prev_qty + filled_qty
                    if prev_qty > 0 and prev_avg is not None:
                        new_avg = (prev_qty * prev_avg + filled_qty * fill_price) / new_qty
                    else:
                        # sin avg previo utilizable, el fill fija el WAC
                        new_avg = fill_price
                    # F2 — espejo económico real en Risk: cantidad ejecutada + WAC.
                    # (portfolio.open_position lo hace on_fill→fill_sync)
                    self._risk.record_position(order.symbol, new_qty, new_avg)
                else:
                    self._log.warning(
                        "BUY fill sin fill_price — WAC NO acumulado (precio UNKNOWN, INV-10) | {} symbol={}",
                        order.order_id,
                        order.symbol,
                    )
                    # F2 (INV-F2-06): la cantidad ejecutada se registra con
                    # precio UNKNOWN (nunca exposición 0); el avg queda None.
                    self._risk.record_position(order.symbol, prev_qty + filled_qty, None)
            else:
                self._log.warning(
                    "BUY fill sin filled_qty — no se acumula WAC | {} symbol={}",
                    order.order_id,
                    order.symbol,
                )
        elif order.side == OrderSide.SELL:
            positions = self._portfolio.snapshot().positions
            existing = next((p for p in positions if p.symbol == order.symbol), None)
            if existing is not None:
                prev_qty = existing.quantity
                avg = existing.avg_entry
                # F1 (INV-08): defensiva — la cantidad cerrada nunca supera lo
                # mantenido, aunque el exchange reporte un fill mayor.
                closed_qty = min(filled_qty, prev_qty) if filled_qty is not None else prev_qty
                remaining = prev_qty - closed_qty
                # F2 (INV-F2-02/03): cierre parcial NO decrementa el conteo de
                # posiciones HELD; solo lo hace el cierre completo (remaining <= 0).
                # (portfolio.close_position lo hace on_fill→fill_sync)
                self._risk.record_position(order.symbol, remaining if remaining > 0 else None, avg)
                if fill_price is not None and avg > 0:
                    # --- settlement canónico ---
                    settlement = Settlement.compute(
                        order_id=order.order_id,
                        symbol=order.symbol,
                        closed_qty=closed_qty,
                        avg_entry_price=avg,
                        exit_price=fill_price,
                        fee_amount_usd=fees,
                        fee_currency=None,  # GAP F7: fee_currency no disponible en F3
                        fee_status=FeeStatus.KNOWN if fees is not None else FeeStatus.UNKNOWN,
                    )
                    order.settlement = settlement
                    # P&L monetario neto: puede ser None si fee_status UNKNOWN
                    net_realized_usd = settlement.net_realized_usd
                    self._risk.record_close(
                        pnl_usd=net_realized_usd,
                        close_position=remaining <= 0,
                    )
                    self._log.debug(
                        "SELL realizó P&L | {} pnl_usd={:+.2f} gross={:+.2f} net={:+.2f} "
                        "avg={:.2f} exit={:.2f} closed_qty={} remaining={} fee_status={}",
                        order.order_id,
                        net_realized_usd,
                        settlement.gross_realized_usd,
                        net_realized_usd,
                        avg,
                        fill_price,
                        closed_qty,
                        remaining,
                        settlement.fee_status,
                    )
                else:
                    # SELL sin precio real: P&L UNKNOWN, no se inventa.
                    # settlement None: downstream consumirá condicionalmente.
                    order.settlement = None
                    net_realized_usd = None
                    self._risk.record_close(
                        pnl_usd=net_realized_usd,
                        close_position=remaining <= 0,
                    )
                    self._log.warning(
                        "SELL fill sin fill_price — P&L UNKNOWN, no se inventa | "
                        "{} symbol={} closed_qty={} remaining={}",
                        order.order_id,
                        order.symbol,
                        closed_qty,
                        remaining,
                    )
            else:
                # SELL sin BUY previo (posición desconocida) — sin entrada WAC.
                # F2: si Risk aún rastrea el símbolo (p. ej. BUY con precio
                # UNKNOWN que OMS no acumuló), se limpia: la posición se da
                # por cerrada; el conteo held-position decrementa (máx. 0).
                # P&L: sin entrada WAC, P&L UNKNOWN; settlement None.
                order.settlement = None
                self._risk.record_close(pnl_usd=None, close_position=True)
                self._risk.record_position(order.symbol, None, None)
                self._log.debug(
                    "SELL sin entrada WAC registrada | {} avg=None exit={}",
                    order.order_id,
                    fill_price,
                )

    def _apply_partial_fill(self, order: Order, state: Optional[OrderState]) -> None:
        """Acumula la cantidad ejecutada de un fill parcial sin cerrar la orden.

        `OrderState.filled_qty` es la cantidad ejecutada acumulada que reporta
        el exchange. La orden permanece abierta (SUBMITTED/CANCELLING); el
        asentamiento económico se difiere a la resolución terminal.
        """
        if state is None:
            return
        if state.filled_qty is not None and state.filled_qty > 0:
            order.filled_qty = state.filled_qty
        if state.fill_price is not None:
            order.fill_price = state.fill_price
        if state.fees is not None:
            order.fees = state.fees
        if order.fill_timestamp is None:
            order.fill_timestamp = datetime.now(timezone.utc)
        self._log.info(
            "Order PARTIALLY_FILLED — orden abierta, qty acumulada | {} status={} filled_qty={} fill_price={}",
            order.order_id,
            order.status.value,
            order.filled_qty,
            order.fill_price,
        )

    def _book_partial_execution(self, order: Order) -> None:
        """Asienta el fill parcial ejecutado cuando la orden termina CANCELLED."""
        if order.filled_qty is None or order.filled_qty <= 0:
            return
        self._apply_fill_accounting(
            order,
            fill_price=order.fill_price,
            filled_qty=order.filled_qty,
            fees=order.fees,
        )
        if self._on_fill:
            try:
                self._on_fill(order)
            except Exception as exc:
                self._log.warning("on_fill callback error | {}", exc)

    def _reject(
        self,
        order: Order,
        reason: str,
        revert_open: bool = False,
    ) -> None:
        """
        Transiciona a REJECTED.

        revert_open=True → la posición había sido contabilizada en record_open
        y debe revertirse porque no se completó.
        """
        order.transition(OrderStatus.REJECTED, reject_reason=reason)
        with self._lock:
            pass  # ARCH-001/010: _open ya no es almacén mutable

        # NOTE (Finding #1 / ARCH-001): revert_open se preserva por
        # compatibilidad de firma pero es no-op. Un BUY rechazado nunca
        # llegó a _fill, entonces portfolio.open_position nunca se ejecutó.
        # No hay estado patrimonial que revertir en el mirror de Risk.
        _ = revert_open  # noqa: F841 — parámetro preservado por compat

        self._log.warning(
            "Order REJECTED | {} reason={}",
            order.order_id,
            reason,
        )
        if self._on_reject:
            try:
                self._on_reject(order)
            except Exception as exc:
                self._log.warning("on_reject callback error | {}", exc)

    def __repr__(self) -> str:
        s = self.summary()
        return f"OMS(open={s['open']} filled={s['filled']} rejected={s['rejected']} halted={self._risk.is_halted})"


# ---------------------------------------------------------------------------
# manage_open_orders — gate de reconciliacion (ADR-0029, B-MD-008 paso 5)
# ---------------------------------------------------------------------------


def manage_open_orders(oms: "OMS", transport: "OrderTransport") -> None:
    """Reconcilia el estado local del OMS contra el exchange (ADR-0029).

    NO es un loop de proceso: OCM opera one-shot por ciclo (execute_live.py
    no tiene while/sleep — el "loop" es el reinicio externo del proceso,
    igual que paper_hydra.py). Por eso esta funcion corre como GATE al
    inicio de cada ciclo (execute_live.execute(), antes de run_once()), no
    como tarea en background: "arranque" = cada invocacion del proceso.

    Dos responsabilidades separadas (F-SUB-01/F-SUB-02, auditoria 2026-08-18):

    1. Resolver ordenes CANCELLING pendientes (SUBMITTED es estado
       test-only — F-SUB-01, nunca persiste en el flujo real; solo
       CANCELLING puede sobrevivir entre ciclos si el proceso murio
       durante una cancelacion en curso). Reusa resolve_cancel — misma
       logica de la carrera CANCEL/FILL, no se duplica.
    2. Detectar huerfanas (F-SUB-02): ordenes que el exchange reporta
       abiertas via fetch_open_orders() pero que el OMS no reconoce
       (perdidas por timeout de create_order, crash, reinicio previo).
       Politica (NautilusTrader/Hummingbot, F-SUB-03): NUNCA se inventa
       un reject ni se cancela automaticamente ante lo desconocido — solo
       se alerta. Decidir que hacer con una huerfana es una decision de
       negocio fuera del alcance de esta reconciliacion mecanica.

    SafeOps: no lanza. Un fallo de transporte se loguea y la funcion
    retorna — el ciclo sigue (fail-soft a nivel gate, consistente con
    execute_live.execute() que nunca deja que un fallo de reconciliacion
    tumbe el ciclo completo).
    """
    log = logger.bind(component="manage_open_orders")

    # 1. Resolver CANCELLING pendientes de ciclos anteriores.
    cancelling = [o for o in oms.open_orders if o.status == OrderStatus.CANCELLING]
    for order in cancelling:
        if not order.exchange_order_id:
            log.warning(
                "orden CANCELLING sin exchange_order_id — no se puede reconciliar | {}",
                order.order_id,
            )
            continue
        try:
            state = transport.fetch_state(order.exchange_order_id)
        except Exception as exc:
            log.warning(
                "fetch_state fallo durante reconciliacion CANCELLING | {} id={} err={}",
                order.order_id,
                order.exchange_order_id,
                exc,
            )
            continue
        oms.resolve_cancel(order.order_id, state)

    # 2. Detectar huerfanas — comparar lo que el exchange reporta abierto
    # contra lo que el OMS reconoce localmente.
    try:
        exchange_open = transport.fetch_open_orders()
    except Exception as exc:
        log.warning("fetch_open_orders fallo — huerfanas no verificables | {}", exc)
        return

    known_exchange_ids = {o.exchange_order_id for o in oms.all_orders if o.exchange_order_id}
    for state in exchange_open:
        if state.order_id and state.order_id not in known_exchange_ids:
            # Politica: alerta, NUNCA auto-cancelar ni inventar estado local
            # (F-SUB-03 / NautilusTrader "unknown -> mantener in-flight").
            log.error(
                "ORDEN HUERFANA detectada — el exchange la reporta abierta pero "
                "OCM no la reconoce | exchange_order_id={} status={}",
                state.order_id,
                state.status.value,
            )
