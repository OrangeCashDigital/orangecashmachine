# -*- coding: utf-8 -*-
"""
shared/contracts/boundaries.py
====================

Contratos explícitos entre Bounded Contexts.

SSOT de todos los protocolos que cruzan fronteras de dominio.
Ningun bounded context importa internals de otro — solo desde aqui
o desde market_data.ports/.

Regla: si necesitas pasar datos entre dos BCs, el tipo va aqui.
       si necesitas que un BC llame a otro, el Protocol va aqui.

Principios: DIP · OCP · SSOT
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional, Protocol, runtime_checkable

from shared.enums import SignalDirection

# =============================================================================
# market_data -> signals
# =============================================================================


@runtime_checkable
class FeatureSource(Protocol):
    """
    Puerto de salida de market_data hacia signals.

    Implementado por: GoldLoader, GoldLoaderAdapter.
    Consumido por: signals (estrategias).
    Desacoplamiento: signals testeable con cualquier mock sin Iceberg.
    """

    def load_features(
        self,
        exchange: str,
        symbol: str,
        timeframe: str,
        market_type: str = "spot",
        **kwargs: Any,
    ) -> Any:
        """
        Retorna DataFrame OHLCV + features.
        Retorna None o DataFrame vacio si no hay datos.
        """
        ...


# =============================================================================
# signals -> execution  (via TradingEngine)
# =============================================================================


@runtime_checkable
class SignalProtocol(Protocol):
    """
    Contrato minimo que execution espera de un Signal.

    Implementado por: trading.domain.strategies.base.Signal
    (se movera a signals/ en la migracion del monolito).
    """

    symbol: str
    timeframe: str
    direction: SignalDirection
    price: float
    confidence: float
    timestamp: datetime

    @property
    def is_actionable(self) -> bool: ...


# =============================================================================
# execution -> risk
# =============================================================================


@runtime_checkable
class RiskGate(Protocol):
    """
    Contrato que execution espera de risk para filtrar senales.

    Implementado por: trading.risk.manager.RiskManager.
    execution no importa RiskManager directamente en tests.
    """

    @property
    def is_halted(self) -> bool:
        """True si el sistema esta en modo emergencia."""
        ...

    def evaluate(self, signal: Any) -> tuple[bool, str]:
        """
        Evalua si la senal puede ejecutarse.

        Returns: (approved, reason)
        reason es '' si approved=True.
        """
        ...


# =============================================================================
# trading -> portfolio  (rebalanceo, ADR-0011)
# =============================================================================


@runtime_checkable
class RebalancePort(Protocol):
    """
    Contrato que trading espera de portfolio para calcular rebalanceo.

    Implementado por: portfolio.services.rebalance_service.RebalanceService.
    trading no importa RebalanceService directamente ni conoce su __init__
    (drift_threshold/min_delta_pct son detalle interno de portfolio).

    ADR-0011: decisión de delegación. portfolio conserva la propiedad
    exclusiva del estado de posiciones (BC-43/ADR-0006).
    """

    def rebalance(
        self,
        state: Any,
        targets: dict[str, float],
        trigger: str = "manual",
    ) -> list[Any]:
        """
        Calcula señales de rebalanceo dado el estado actual y los targets.

        state  : duck-type de portfolio.models.position.PortfolioState.
                 Tipado Any — shared no importa portfolio (BC-01/BC-34,
                 contrato de import-linter, ni siquiera bajo TYPE_CHECKING).
        Returns: duck-type de list[portfolio.services.rebalance_service.RebalanceSignal].

        SafeOps: nunca lanza — retorna lista vacía en error.
        """
        ...

    def validate_targets(self, targets: dict[str, float]) -> tuple[bool, str]:
        """
        Valida que los targets sean coherentes.

        Returns (valid, error_message). error_message vacío si valid=True.
        """
        ...


# =============================================================================
# portfolio -> trading  (RiskManager consume vía port — ADR-0030, B-MD-009)
# =============================================================================


@dataclass(frozen=True)
class BalanceSnapshot:
    """
    Estado del balance de una cuenta en un instante (ADR-0030, B-MD-009).

    Snapshot inmutable del saldo. `age_ms(now_ms)` calcula la edad para
    freshness (B-MD-001). El consumidor (RiskManager) valida freshness
    antes de usar el snapshot para sizing/drawdown.

    Atributos
    ---------
    currency              — "USDT", "USD", "BTC", etc.
    total                 — walletBalance (equity total en USD)
    available_operational — totalAvailableBalance (UNIFIED, disponible operativo)
    locked                — totalOrderIM + totalPositionIM
    unrealised_pnl        — P&L no realizado
    read_at_ms            — timestamp de lectura (epoch ms, UTC)
    source                — "bybit" | "test" | ... (trazabilidad)
    """

    currency: str
    total: float
    available_operational: float
    locked: float
    unrealised_pnl: float
    read_at_ms: int
    source: str = "unknown"

    def age_ms(self, now_ms: int) -> int:
        """Edad del snapshot en milisegundos. Caller pasa `now_ms` para testear sin reloj real."""
        return now_ms - self.read_at_ms


@runtime_checkable
class BalancePort(Protocol):
    """
    Contrato de consulta de balance real del exchange (ADR-0030, B-MD-009).

    SSOT: el balance vive en Portfolio. RiskManager consume vía este port,
    nunca directamente del exchange (evita segunda fuente de verdad).

    Implementado por: _BybitBalanceSource en portfolio/bootstrap/composition_root.py
    (BC-50: único punto autorizado a importar CCXT en portfolio).
    Consumido por: RiskManager (sizing/drawdown), PortfolioReconciler.

    Fail-closed: si no puede leer, lanza. NO retorna None ni valor mágico.
    """

    def get_balance(self, currency: str = "USDT") -> BalanceSnapshot:
        """Retorna snapshot del balance. Fail-closed: lanza si no puede leer."""
        ...


# =============================================================================
# portfolio -> trading (PositionViewPort — lectura inmutable)
# =============================================================================


@runtime_checkable
class PositionViewPort(Protocol):
    """Puerto de lectura de posiciones abiertas."""

    def get_position(self, symbol: str) -> Optional[Any]: ...
    def list_positions(self) -> list[Any]: ...


@dataclass(frozen=True)
class FreshnessSnapshot:
    """
    Estado de freshness de un stream de datos de mercado (B-MD-001).

    Snapshot inmutable de la frescura de un feed. `is_stale` indica si los
    datos son obsoletos respecto al umbral configurado para el tipo de stream.

    Atributos
    ---------
    stream_id       — identificador del stream (ej. "ws:bybit:BTC/USDT")
    stream_type     — "ws_trades" | "rest_backfill" | "rest_recovery" | "replay"
    last_seen_ms    — timestamp del último dato recibido (epoch ms, UTC)
    lag_ms          — demora entre last_seen_ms y ahora (now_ms - last_seen_ms)
    is_stale        — True si lag_ms > threshold_ms
    staleness_reason — razón del stale (None si no está stale)
    threshold_ms    — umbral configurado para este tipo de stream
    read_at_ms      — timestamp de lectura del snapshot (epoch ms, UTC)
    source          — "gap_aware_stream" | "test" | ...
    """

    stream_id: str
    stream_type: str
    last_seen_ms: int
    lag_ms: int
    is_stale: bool
    staleness_reason: str | None
    threshold_ms: int
    read_at_ms: int
    source: str = "unknown"


@runtime_checkable
class FreshnessPort(Protocol):
    """
    Contrato de consulta de freshness de datos de mercado (B-MD-001).

    SSOT: el estado de freshness vive en market_data (GapAwareStream).
    Consumido por: trading (OMS pre-submit), portfolio, RiskManager.

    Implementado por: GapAwareStream en
    market_data/adapters/inbound/websocket/gap_aware_stream.py.

    Fail-closed: si no puede determinar freshness, lanza. NO retorna None.
    """

    def get_freshness(self, stream_id: str) -> FreshnessSnapshot:
        """
        Retorna el estado de freshness de un stream.

        Fail-closed: lanza si no puede determinar la freshness.
        """
        ...


@runtime_checkable
class OrderEventPublisherPort(Protocol):
    """Contrato de publicación de eventos de dominio (OMS → Kafka)."""

    def publish(self, topic: str, event: object) -> None:
        """Publica un evento de dominio en el topic indicado."""
        ...


@runtime_checkable
class ExecutionGuardPort(Protocol):
    """Contrato del kill switch de ejecución (ADR-0063).

    Implementación concreta: ocm.runtime.guard.ExecutionGuard.
    Compartido entre trading (DI vía composition root) y market_data
    (singleton de proceso vía guard_context). La abstracción vive en el
    shared kernel para que ningún BC dependa del otro.
    """

    @property
    def stop_reason(self) -> Optional[str]:
        """Razón de parada — None si el guard no está activo."""
        ...

    def should_stop(self) -> bool:
        """True si el guard indica que la ejecución debe detenerse."""
        ...

    def trigger(self, reason: str) -> None:
        """Activa el kill switch con razón explícita. Idempotente."""
        ...

    def record_error(self, reason: str = "") -> None:
        """Registra un error; puede activar el kill switch por umbral."""
        ...

    def record_success(self) -> None:
        """Registra éxito y resetea el contador de errores consecutivos."""
        ...

    def start(self) -> None:
        """Marca el inicio de la sesión de ejecución."""
        ...

    def stop(self) -> None:
        """Detención limpia al finalizar (llamar en finally)."""
        ...

    def summary(self) -> dict[str, Any]:
        """Resumen del estado del guard para record_run / logging."""
        ...


# =============================================================================
# market_data -> trading (MarketDataViewPort — lectura pública del order book L2)
# =============================================================================


@runtime_checkable
class MarketDataViewPort(Protocol):
    """
    Vista de lectura del order book L2 reconstruido (schema v2).

    Implementado por: market_data.application.processing.book_builder.BookBuilder
    Consumido por   : B-MD-004 (trading/risk, Fase 2)
    """

    @property
    def stale_threshold_ms(self) -> int:
        """Umbral de staleness configurado (ms) para evaluar not_stale."""
        ...

    def mid_price(self, exchange: str, symbol: str) -> Optional[str]: ...
    def best_bid(self, exchange: str, symbol: str) -> Optional[str]: ...
    def best_ask(self, exchange: str, symbol: str) -> Optional[str]: ...
    def spread(self, exchange: str, symbol: str) -> Optional[str]: ...
    def depth(self, exchange: str, symbol: str) -> Optional[int]: ...

    def is_ready(self, exchange: str, symbol: str, now_ms: int) -> bool:
        """has_snapshot AND not_stale (C1). now_ms se pasa explícito (testeable)."""
        ...
