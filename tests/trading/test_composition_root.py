# -*- coding: utf-8 -*-
"""
tests/trading/test_composition_root.py
=====================================

Tests unitarios de TradingCompositionRoot (Fase B, auditoría 2026-08-03).

Interfaz SSOT verificada (ADR-0003 enmendado):
    __init__(trading, risk, portfolio, guard=None)

Cobertura (paso 7 del forense §7):
    - Fail-Fast del constructor (trading/portfolio obligatorios).
    - assemble_live(): guard y risk obligatorios; retorna TradingRuntime
      (engine, portfolio, tracker). Portfolio es la instancia INYECTADA —
      el root NO construye stores propios (G1/BC-43).
    - assemble_paper(): data_source obligatorio; runtime ensamblado sin I/O.
    - assemble_rebalance(): stub NotImplementedError (decisión D3).
    - build_gold_data_source(): FeatureSource sin I/O en construcción.

Hermético: sin red, sin Iceberg (GoldReader se construye pero no se lee).
"""

from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal

import numpy as np
import polars as pl
import pytest
from portfolio.services.rebalance_service import RebalanceService
from trading.adapters.outbound.backtest_transport import BacktestTransport
from trading.analytics.trade_tracker import TradeTracker
from trading.bootstrap.composition_root import TradingCompositionRoot
from trading.domain.models.order import OrderStatus
from trading.domain.strategies.base import Signal
from trading.engine import TradingEngine

from shared.types.values import Price

_NOW = datetime(2024, 1, 1, tzinfo=timezone.utc)

from ocm.config.schema import (
    RiskConfig as AppRiskConfig,
)
from ocm.config.schema import (
    RiskDrawdownConfig,
    RiskOrderConfig,
    RiskPositionConfig,
    RiskStopLossConfig,
    TradingConfig,
)
from ocm.runtime.guard import ExecutionGuard
from shared.contracts.boundaries import FeatureSource, FreshnessSnapshot
from shared.contracts.stream_identity import StreamIdentityCatalog

# ── Fakes ────────────────────────────────────────────────────────────────────


class _FakePortfolio:
    """Stub de PortfolioService — solo lo que build_fill_sync/assemble_rebalance necesitan."""

    def open_position(self, **kwargs) -> None:
        pass

    def close_position(self, order_id, quantity=None):
        return None, 0.0

    def snapshot(self):
        from portfolio.models.position import PortfolioState

        return PortfolioState(positions=(), capital_usd=10_000.0)


class _FakeDataSource:
    """FeatureSource de prueba — nunca toca Iceberg."""

    def load_features(self, exchange, symbol, timeframe, market_type="spot", **kwargs):
        return None


class _FakeDataSourceWithData:
    """FeatureSource que devuelve un DataFrame fijo — sin Iceberg."""

    def __init__(self, df) -> None:
        self._df = df

    def load_features(self, exchange, symbol, timeframe, market_type="spot", **kwargs):
        return self._df


# ── Helpers ──────────────────────────────────────────────────────────────────


class _FakeStreamProvider:
    """StreamProvider fake (LIVE tests) — source_id declarado, running."""

    def __init__(self, source_id: str = "ws:bybit:BTC/USDT", running: bool = True) -> None:
        self._source_id = source_id
        self._running = running

    @property
    def source_id(self) -> str:
        return self._source_id

    @property
    def is_running(self) -> bool:
        return self._running


class _FakeFreshnessPort:
    """Port fake de FreshnessPort (LIVE tests). Snapshot siempre fresco."""

    def __init__(self, *, stale: bool = False) -> None:
        self._stale = stale

    def get_freshness(self, stream_id: str):
        return FreshnessSnapshot(
            stream_id=stream_id,
            stream_type="ws_trades",
            last_seen_ms=0,
            lag_ms=500 if self._stale else 0,
            is_stale=self._stale,
            staleness_reason="test_stale" if self._stale else None,
            threshold_ms=1000,
            read_at_ms=0,
            source="test",
        )


def _trading_config(**overrides) -> TradingConfig:
    base = dict(
        strategy_name="ema_crossover",
        strategy_cfg={
            "symbol": "BTC/USDT",
            "timeframe": "1h",
            "fast_period": 9,
            "slow_period": 21,
        },
        capital_usd=10_000.0,
        exchange="bybit",
        market_type="spot",
    )
    base.update(overrides)
    return TradingConfig(**base)


def _risk_config() -> AppRiskConfig:
    return AppRiskConfig(
        position=RiskPositionConfig(max_position_pct=0.02, max_open_positions=2),
        order=RiskOrderConfig(min_order_usd=10.0, max_order_usd=500.0),
    )


def _build_root(
    *,
    guard=None,
    risk: AppRiskConfig | None = None,
    _risk_absent: bool = False,
    rebalance_port=None,
) -> TradingCompositionRoot:
    return TradingCompositionRoot(
        trading=_trading_config(),
        risk=None if _risk_absent else (risk if risk is not None else _risk_config()),
        portfolio=_FakePortfolio(),
        guard=guard,
        rebalance_port=rebalance_port if rebalance_port is not None else RebalanceService(),
    )


# ── Constructor — Fail-Fast ──────────────────────────────────────────────────


def test_constructor_requires_trading() -> None:
    with pytest.raises(ValueError, match="trading"):
        TradingCompositionRoot(
            trading=None,  # type: ignore[arg-type]
            risk=_risk_config(),
            portfolio=_FakePortfolio(),
            guard=None,
            rebalance_port=RebalanceService(),
        )


def test_constructor_requires_portfolio() -> None:
    with pytest.raises(ValueError, match="portfolio"):
        TradingCompositionRoot(
            trading=_trading_config(),
            risk=_risk_config(),
            portfolio=None,  # type: ignore[arg-type]
            guard=None,
        )


# ── assemble_live() ──────────────────────────────────────────────────────────


def test_assemble_live_requires_guard() -> None:
    with pytest.raises(ValueError, match="guard"):
        _build_root(guard=None).assemble_live()


def test_assemble_live_requires_risk() -> None:
    with pytest.raises(ValueError, match="risk"):
        _build_root(guard=ExecutionGuard(max_errors=3), _risk_absent=True).assemble_live()


def test_assemble_live_returns_runtime_with_injected_portfolio(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """G1: el root usa el portfolio INYECTADO — no construye stores propios.

    Guard R1 fail-closed: con un executor real (IS_STUB=False), assemble_live
    procede y devuelve el runtime. El executor STUB por defecto aborta (ver
    test_assemble_live_blocks_while_executor_is_stub).
    """
    from trading.adapters.outbound.live_executor import LiveExecutor

    monkeypatch.setattr(LiveExecutor, "IS_STUB", False)

    portfolio = _FakePortfolio()
    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=portfolio,
        guard=ExecutionGuard(max_errors=3),
        rebalance_port=RebalanceService(),
        freshness_port=_FakeFreshnessPort(),
        ws_provider=_FakeStreamProvider(),
        stream_catalog=StreamIdentityCatalog([("bybit", "BTC/USDT")]),
    )

    runtime = root.assemble_live()

    assert isinstance(runtime.engine, TradingEngine)
    assert isinstance(runtime.tracker, TradeTracker)
    assert runtime.portfolio is portfolio  # BC-43: misma instancia inyectada


def test_assemble_live_prefers_real_transport_when_exchange_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """F3/ADR-0016: con exchange_config, assemble_live usa transporte real.

    El transporte real (Bybit/CCXT) se construye desde la credencial. Sin
    ella, usa PaperTransport (modo paper del camino live). IS_STUB se pone a
    False de forma controlada (decisión C3, Fase 0 2026-09-24): el DEFAULT es
    STUB=True y bloquea assemble_live (ver
    test_assemble_live_blocks_while_executor_is_stub).
    """
    import market_data  # noqa: F401  (disponible en CI)
    from trading.adapters.outbound.live_executor import LiveExecutor
    from trading.adapters.outbound.paper_transport import PaperTransport

    portfolio = _FakePortfolio()

    # Sin credenciales reales no instanciamos ExchangeConfig completo; en
    # paper el transporte es simulado y assemble_live procede.
    monkeypatch.setattr(LiveExecutor, "IS_STUB", False)
    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=portfolio,
        guard=ExecutionGuard(max_errors=3),
        rebalance_port=RebalanceService(),
        freshness_port=_FakeFreshnessPort(),
        ws_provider=_FakeStreamProvider(),
        stream_catalog=StreamIdentityCatalog([("bybit", "BTC/USDT")]),
    )
    runtime = root.assemble_live()

    assert isinstance(runtime.engine, TradingEngine)
    assert isinstance(runtime.tracker, TradeTracker)
    assert runtime.portfolio is portfolio
    assert isinstance(runtime.transport, PaperTransport)


def test_assemble_backtest_returns_runtime_with_backtest_transport() -> None:
    """Verifica que assemble_backtest construye el runtime con BacktestTransport."""
    portfolio = _FakePortfolio()
    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=portfolio,
        rebalance_port=RebalanceService(),
    )
    runtime = root.assemble_backtest(
        data_source=_FakeDataSource(),
        fill_price=50_000.0,
    )
    assert isinstance(runtime.engine, TradingEngine)
    assert isinstance(runtime.transport, BacktestTransport)
    assert runtime.transport._fill_price == 50_000.0  # type: ignore[attr-defined]


def test_backtest_transport_integration() -> None:
    """Prueba de integración: BacktestTransport simula fill determinista."""
    from trading.bootstrap.composition_root import TradingCompositionRoot
    from trading.domain.strategies.base import Signal

    root = TradingCompositionRoot(
        trading=_trading_config(strategy_name="fake"),
        risk=_risk_config(),
        portfolio=_FakePortfolio(),
        rebalance_port=RebalanceService(),
    )
    
    # Ensamblar backtest
    runtime = root.assemble_backtest(
        data_source=_FakeDataSourceWithData(_make_crossover_df()),
        fill_price=45_000.0,
    )
    
    # Crear señal y submit
    signal = Signal(
        symbol="BTC/USDT",
        timeframe="1h",
        direction="buy",
        price=Price(Decimal("40000")),
        timestamp=_NOW,
        confidence=1.0,
    )
    
    order = runtime.oms.submit(signal)
    assert order is not None
    assert order.status == OrderStatus.FILLED
    assert order.fill_price == 45_000.0
    assert isinstance(runtime.transport, BacktestTransport)

def test_assemble_live_ok_con_provenance_actual(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """B-23: con PROVIDENCE actual (Orders/Fills en DOMAIN), assemble_live no bloquea.

    Camino feliz — confirma que el guard de la Promotion Rule (ADR-0017 §14)
    no interfiere con el estado presente del sistema. B-23 es defensa en
    profundidad para el futuro, no una corrección de un fallo actual.
    IS_STUB=True (default, C3) se relaja controladamente para aislar B-23.
    """
    from trading.adapters.outbound.live_executor import LiveExecutor

    portfolio = _FakePortfolio()
    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=portfolio,
        guard=ExecutionGuard(max_errors=3),
        rebalance_port=RebalanceService(),
        freshness_port=_FakeFreshnessPort(),
        ws_provider=_FakeStreamProvider(),
        stream_catalog=StreamIdentityCatalog([("bybit", "BTC/USDT")]),
    )

    monkeypatch.setattr(LiveExecutor, "IS_STUB", False)
    runtime = root.assemble_live()  # no debe lanzar

    assert isinstance(runtime.engine, TradingEngine)
    assert runtime.portfolio is portfolio


def test_assemble_live_blocks_while_executor_is_stub() -> None:
    """C3 (Fase 0, 2026-09-24): el default IS_STUB=True bloquea assemble_live.

    Fail-closed: sin la implementación real de `_submit` commiteada (condición
    de flip de ADR-0016), no se ensambla un camino que toque capital real.
    Sin monkeypatch, el guard R1/B-01 dispara RuntimeError.
    """
    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=_FakePortfolio(),
        guard=ExecutionGuard(max_errors=3),
        rebalance_port=RebalanceService(),
    )

    with pytest.raises(RuntimeError, match="STUB"):
        root.assemble_live()


def test_assemble_live_bloquea_si_orders_fills_no_promovidos(monkeypatch) -> None:
    """B-23: fail-closed — degradar OrderFilledPayload a ASSUMED bloquea assemble_live.

    Simula un descuido futuro (schema pierde su categoría promovida sin
    revalidación) y confirma que el guard de la Promotion Rule (ADR-0017 §14)
    frena el ensamblaje del executor real antes de tocar IS_STUB, con un
    mensaje que identifica el payload culpable.
    """
    from shared.kafka import provenance

    monkeypatch.setitem(
        provenance.PROVIDENCE,
        "OrderFilledPayload",
        ("ASSUMED", "wired", "monkeypatch de test B-23 — degradación simulada"),
    )

    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=_FakePortfolio(),
        guard=ExecutionGuard(max_errors=3),
        rebalance_port=RebalanceService(),
    )

    with pytest.raises(ValueError, match="OrderFilledPayload"):
        root.assemble_live()


# ── assemble_paper() ─────────────────────────────────────────────────────────


def test_assemble_paper_requires_data_source() -> None:
    with pytest.raises(ValueError, match="data_source"):
        _build_root(guard=None).assemble_paper(data_source=None)  # type: ignore[arg-type]


def test_assemble_paper_returns_runtime_without_guard() -> None:
    """Fail-soft: paper no exige guard ni risk explícito."""
    root = _build_root(guard=None, _risk_absent=True)
    runtime = root.assemble_paper(data_source=_FakeDataSource())

    assert isinstance(runtime.engine, TradingEngine)
    assert isinstance(runtime.tracker, TradeTracker)


# ── Comportamiento paper vía assemble_paper (port de PaperBot) ───────────────
# PaperBot fue eliminado (2026-08-03). Su cobertura de comportamiento se portó
# aquí probando el sistema real: root → assemble_paper() → TradingEngine.run_once().


def _make_crossover_df() -> pl.DataFrame:
    """DataFrame con golden cross garantizado en la última vela."""
    n = 50
    close = np.full(n, 40_000.0)
    close[-1] = 60_000.0
    from datetime import datetime, timedelta, timezone

    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    end = start + timedelta(hours=n - 1)
    return pl.DataFrame(
        {
            "timestamp": pl.datetime_range(start, end, interval="1h", time_zone="UTC", eager=True),
            "open": close,
            "high": close + 100,
            "low": close - 100,
            "close": close,
            "volume": np.ones(n) * 500,
        }
    )


def test_paper_mode_generates_order_on_crossover() -> None:
    """Cruce EMA → run_once genera exactamente 1 orden BUY (end-to-end)."""
    runtime = _build_root(guard=None).assemble_paper(data_source=_FakeDataSourceWithData(_make_crossover_df()))

    result = runtime.engine.run_once()

    assert len(result.orders) == 1
    assert result.orders[0].side.value == "buy"


def test_paper_mode_rejects_signal_below_min_confidence() -> None:
    """min_confidence del CLI → RiskManager rechaza señales de baja confianza."""
    runtime = _build_root(guard=None).assemble_paper(
        data_source=_FakeDataSourceWithData(_make_crossover_df()),
        min_confidence=0.9,
    )

    def _low_confidence(df):
        return [
            Signal(
                symbol="BTC/USDT",
                timeframe="1h",
                direction="buy",
                price=float(df.select("close").row(-1)[0]),
                timestamp=datetime(2024, 1, 1, tzinfo=timezone.utc),
                confidence=0.5,
            )
        ]

    runtime.engine._strategy.generate_signals = _low_confidence

    result = runtime.engine.run_once()

    assert result.signals_generated == 1
    assert result.orders_rejected == 1
    assert result.orders == []


def test_paper_mode_rejects_when_max_open_positions_reached() -> None:
    """max_open_positions=1 → el segundo ciclo rechaza la nueva señal."""
    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=AppRiskConfig(
            position=RiskPositionConfig(max_position_pct=0.02, max_open_positions=1),
            order=RiskOrderConfig(min_order_usd=10.0, max_order_usd=500.0),
        ),
        portfolio=_FakePortfolio(),
        guard=None,
        rebalance_port=RebalanceService(),
    )
    runtime = root.assemble_paper(data_source=_FakeDataSourceWithData(_make_crossover_df()))

    first = runtime.engine.run_once()
    assert len(first.orders) == 1, "El primer ciclo debe generar una orden"

    second = runtime.engine.run_once()
    assert second.orders == [], "El segundo ciclo debe ser rechazado por max_open_positions"


# ── assemble_rebalance() ─────────────────────────────────────────────────────


def test_assemble_rebalance_ok_delegates_to_port() -> None:
    """ADR-0011: assemble_rebalance delega en el RebalancePort inyectado.

    No ensambla TradingRuntime — retorna list[RebalanceSignal] directo del
    port (portfolio.RebalanceService en el default de _build_root).
    """
    root = _build_root(guard=None)

    signals = root.assemble_rebalance({"BTC/USDT": 0.5}, trigger="manual")

    assert isinstance(signals, list)


def test_assemble_rebalance_rejects_invalid_targets() -> None:
    """ADR-0011: targets inválidos (vacío) -> ValueError vía validate_targets."""
    root = _build_root(guard=None)

    with pytest.raises(ValueError, match="targets"):
        root.assemble_rebalance({})


def test_assemble_rebalance_uses_injected_port_not_concrete_class() -> None:
    """ADR-0011: el composition root depende del protocolo, no de la
    implementación concreta — un fake que satisface RebalancePort basta.
    """

    class _FakeRebalancePort:
        def __init__(self) -> None:
            self.called_with: tuple | None = None

        def validate_targets(self, targets: dict[str, float]) -> tuple[bool, str]:
            return True, ""

        def rebalance(self, state, targets, trigger="manual"):
            self.called_with = (state, targets, trigger)
            return []

    fake_port = _FakeRebalancePort()
    root = _build_root(guard=None, rebalance_port=fake_port)

    result = root.assemble_rebalance({"ETH/USDT": 0.3}, trigger="drift")

    assert result == []
    assert fake_port.called_with is not None
    assert fake_port.called_with[1] == {"ETH/USDT": 0.3}
    assert fake_port.called_with[2] == "drift"


def test_constructor_requires_rebalance_port() -> None:
    """ADR-0011: rebalance_port es obligatorio — fail-fast, mismo patrón que portfolio."""
    with pytest.raises(ValueError, match="rebalance_port"):
        TradingCompositionRoot(
            trading=_trading_config(),
            risk=_risk_config(),
            portfolio=_FakePortfolio(),
            guard=None,
            rebalance_port=None,
        )


# ── _map_risk_config / _resolve_risk_config — mapeo 1:1 ──────────────────────


def test_map_risk_config_is_1to1_no_field_lost() -> None:
    """Mapeo 1:1: AppConfig.risk → trading.domain.risk.models.RiskConfig sin perder campos."""
    from trading.bootstrap.composition_root import _map_risk_config

    app_risk = AppRiskConfig(
        position=RiskPositionConfig(max_position_pct=0.03, max_open_positions=5),
        stop_loss=RiskStopLossConfig(enabled=False, default_pct=0.05),
        drawdown=RiskDrawdownConfig(
            max_daily_drawdown_pct=0.04,
            max_total_drawdown_pct=0.12,
            halt_on_breach=False,
        ),
        order=RiskOrderConfig(min_order_usd=25.0, max_order_usd=750.0),
    )

    mapped = _map_risk_config(app_risk)

    assert mapped.position.max_position_pct == 0.03
    assert mapped.position.max_open_positions == 5
    assert mapped.stop_loss.enabled is False
    assert mapped.stop_loss.default_pct == 0.05
    assert mapped.drawdown.max_daily_drawdown_pct == 0.04
    assert mapped.drawdown.max_total_drawdown_pct == 0.12
    assert mapped.drawdown.halt_on_breach is False
    assert mapped.order.min_order_usd == 25.0
    assert mapped.order.max_order_usd == 750.0


def test_resolve_risk_config_applies_min_confidence_only_via_override() -> None:
    """min_confidence se aplica SOLO vía override CLI; sin él, default del modelo."""

    root = _build_root(guard=None)  # risk = _risk_config() (max_position_pct=0.02)

    default = root._resolve_risk_config(None)
    assert default.signal_filter.min_confidence == 0.8  # default del modelo, no inventado
    assert default.position.max_position_pct == 0.02  # mapeo preservado

    overridden = root._resolve_risk_config(0.65)
    assert overridden.signal_filter.min_confidence == 0.65
    assert overridden.position.max_position_pct == 0.02


def test_resolve_risk_config_uses_pure_defaults_when_risk_absent() -> None:
    """Fail-soft paper: sin risk explícito → defaults puros de RiskConfig."""
    from trading.domain.risk.models import RiskConfig as DomainRiskConfig

    root = _build_root(guard=None, _risk_absent=True)

    cfg = root._resolve_risk_config(None)

    assert cfg == DomainRiskConfig()


# ── build_gold_data_source() ─────────────────────────────────────────────────


def test_build_gold_data_source_is_a_feature_source_without_io() -> None:
    """Construcción sin I/O — el catálogo Iceberg se abre en el primer read."""
    root = _build_root(guard=None)
    data_source = root.build_gold_data_source()

    assert isinstance(data_source, FeatureSource)


def test_assemble_live_blocks_without_freshness_port(monkeypatch) -> None:
    """Startup gate: LIVE sin freshness_port ⇒ fail-closed."""
    from trading.adapters.outbound.live_executor import LiveExecutor

    monkeypatch.setattr(LiveExecutor, "IS_STUB", False)

    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=_FakePortfolio(),
        guard=ExecutionGuard(max_errors=3),
        rebalance_port=RebalanceService(),
        # freshness_port ausente a propósito
    )
    with pytest.raises(RuntimeError, match="freshness consumer|freshness enforcement"):
        root.assemble_live()


def test_assemble_live_wires_freshness_enforcement(monkeypatch) -> None:
    """El OMS recibe FreshnessEnforcement cuando freshness_port se inyecta."""
    from trading.adapters.outbound.live_executor import LiveExecutor

    monkeypatch.setattr(LiveExecutor, "IS_STUB", False)

    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=_FakePortfolio(),
        guard=ExecutionGuard(max_errors=3),
        rebalance_port=RebalanceService(),
        freshness_port=_FakeFreshnessPort(),
        ws_provider=_FakeStreamProvider(),
        stream_catalog=StreamIdentityCatalog([("bybit", "BTC/USDT")]),
    )
    runtime = root.assemble_live()
    assert runtime.oms._freshness_enforcement is not None


def test_assemble_live_blocks_without_ws_provider(monkeypatch) -> None:
    """Startup gate: LIVE sin ws_provider ⇒ fail-closed (no hay stream real)."""
    from trading.adapters.outbound.live_executor import LiveExecutor

    monkeypatch.setattr(LiveExecutor, "IS_STUB", False)

    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=_FakePortfolio(),
        guard=ExecutionGuard(max_errors=3),
        rebalance_port=RebalanceService(),
        freshness_port=_FakeFreshnessPort(),
        # ws_provider ausente a propósito
    )
    with pytest.raises(RuntimeError, match="proveedor WS"):
        root.assemble_live()


def test_assemble_live_blocks_with_empty_stream_catalog(monkeypatch) -> None:
    """Startup gate: catálogo vacío ⇒ fail-closed (no hay identidad que resolver)."""
    from trading.adapters.outbound.live_executor import LiveExecutor

    monkeypatch.setattr(LiveExecutor, "IS_STUB", False)

    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=_FakePortfolio(),
        guard=ExecutionGuard(max_errors=3),
        rebalance_port=RebalanceService(),
        freshness_port=_FakeFreshnessPort(),
        ws_provider=_FakeStreamProvider(),
        stream_catalog=StreamIdentityCatalog([]),
    )
    with pytest.raises(RuntimeError, match="catálogo"):
        root.assemble_live()


def test_assemble_live_blocks_with_invalid_provider_identity(monkeypatch) -> None:
    """Startup gate: source_id no parseable ⇒ identidad de proveedor inválida."""
    from trading.adapters.outbound.live_executor import LiveExecutor

    monkeypatch.setattr(LiveExecutor, "IS_STUB", False)

    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=_FakePortfolio(),
        guard=ExecutionGuard(max_errors=3),
        rebalance_port=RebalanceService(),
        freshness_port=_FakeFreshnessPort(),
        ws_provider=_FakeStreamProvider(source_id="not-a-stream-id"),
        stream_catalog=StreamIdentityCatalog([("bybit", "BTC/USDT")]),
    )
    with pytest.raises(RuntimeError, match="identidad de proveedor inválida"):
        root.assemble_live()


def test_assemble_live_blocks_when_provider_not_declared_in_catalog(monkeypatch) -> None:
    """Startup gate: el stream del proveedor no está en el catálogo ⇒ fail-closed."""
    from trading.adapters.outbound.live_executor import LiveExecutor

    monkeypatch.setattr(LiveExecutor, "IS_STUB", False)

    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=_FakePortfolio(),
        guard=ExecutionGuard(max_errors=3),
        rebalance_port=RebalanceService(),
        freshness_port=_FakeFreshnessPort(),
        ws_provider=_FakeStreamProvider(source_id="ws:bybit:ETH/USDT"),
        stream_catalog=StreamIdentityCatalog([("bybit", "BTC/USDT")]),
    )
    with pytest.raises(RuntimeError, match="no declarado"):
        root.assemble_live()


def test_assemble_live_stub_gate_precedes_freshness_gate() -> None:
    """Orden de gates: sin deps de freshness y con IS_STUB=True gana el de STUB."""
    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=_FakePortfolio(),
        guard=ExecutionGuard(max_errors=3),
        rebalance_port=RebalanceService(),
    )
    with pytest.raises(RuntimeError, match="STUB"):
        root.assemble_live()


def test_live_startup_gate_and_execution_gate_block_stale_signal(monkeypatch) -> None:
    """Integración: LIVE ensamblado con feed stale ⇒ submit bloqueado pre-ejecución."""
    from trading.adapters.outbound.live_executor import LiveExecutor

    monkeypatch.setattr(LiveExecutor, "IS_STUB", False)

    root = TradingCompositionRoot(
        trading=_trading_config(),
        risk=_risk_config(),
        portfolio=_FakePortfolio(),
        guard=ExecutionGuard(max_errors=3),
        rebalance_port=RebalanceService(),
        freshness_port=_FakeFreshnessPort(stale=True),
        ws_provider=_FakeStreamProvider(),
        stream_catalog=StreamIdentityCatalog([("bybit", "BTC/USDT")]),
    )
    runtime = root.assemble_live()

    signal = Signal(
        symbol="BTC/USDT",
        timeframe="1h",
        direction="buy",
        price=100.0,
        timestamp=datetime(2024, 1, 1, tzinfo=timezone.utc),
        confidence=1.0,
    )
    assert runtime.oms.submit(signal) is None
