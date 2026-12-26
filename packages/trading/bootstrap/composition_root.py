# -*- coding: utf-8 -*-
"""
trading/bootstrap/composition_root.py
=======================================

TradingCompositionRoot — punto único de ensamblado del bounded context trading.

Interfaz SSOT (ADR-0003, enmendado 2026-08-03)
-----------------------------------------------
    TradingCompositionRoot.__init__(trading, risk, portfolio, guard=None)

    trading   : ocm.config.schema.TradingConfig   — estrategia / capital / exchange.
    risk      : ocm.config.schema.RiskConfig      — límites de riesgo (AppConfig.risk).
    portfolio : PortfolioService ya ensamblado    — inyectado (BC-43/ADR-0006).
    guard     : ExecutionGuard | None             — kill switch (obligatorio en live).

Historial
---------
v1 (bc21c52): extracción mecánica con imports a paths inexistentes
              (trading.application.*) — nunca pudo importarse.
v2 (WIP):     interfaz ``__init__(config: TradingConfig)`` — DESCARTADA por la
              auditoría 2026-08-03 (H3): contradice el ADR-0003 real. No es
              base a corregir; se parte de cero.
v3 (este):    reconstruida desde cero con la interfaz aprobada
              ``__init__(trading, risk, portfolio, guard=None)``.

Guardrails de la auditoría 2026-08-03
--------------------------------------
- NO se reconstruyen ``_build_position_store_*``/``_build_portfolio`` del
  forense: predatan ADR-0006/BC-43 y violarían BC-43 directamente. El único
  constructor legítimo de PositionStore es ``PortfolioCompositionRoot.assemble()``;
  aquí portfolio llega ya ensamblado (decisión D2).
- ``RedisFactory`` queda OBSOLETO: portfolio es el único dueño de Redis. No se
  recrea.
- El único import de market_data permitido (BC-50) vive en este módulo:
  ``build_gold_data_source()`` → GoldReader (lazy, SafeOps en tests/CI).

Principios: DIP . SRP . DRY . SSOT . SafeOps (fail-fast en live, fail-soft en paper)
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Optional

from loguru import logger
from trading.domain.risk.models import (
    DrawdownConfig,
    OrderLimits,
    PositionConfig,
    RiskConfig,
    StopLossConfig,
)
from trading.ports.outbound.transport import (
    ExchangeOrderStatus,
    OrderState,
    OrderTransport,
)

from ocm.runtime.guard import ExecutionGuard
from shared.contracts.boundaries import FeatureSource, FreshnessPort
from shared.contracts.stream_identity import (
    StreamIdentityCatalog,
    StreamProvider,
)
from shared.kafka.provenance import require_promoted

if TYPE_CHECKING:
    from portfolio.services.portfolio_service import PortfolioService
    from portfolio.services.rebalance_service import RebalanceSignal
    from trading.analytics.trade_tracker import TradeTracker
    from trading.application.freshness_enforcement import FreshnessEnforcement
    from trading.application.oms import OMS
    from trading.engine import TradingEngine
    from trading.ports.inbound.freshness_consumer import FreshnessConsumerPort

    from ocm.config.schema import ExchangeConfig, TradingConfig
    from ocm.config.schema import RiskConfig as AppRiskConfig
    from shared.contracts.boundaries import FreshnessSnapshot, RebalancePort

__all__ = ["TradingCompositionRoot", "TradingRuntime"]


# ---------------------------------------------------------------------------
# TradingRuntime
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class TradingRuntime:
    """Resultado tipado de assemble_live()/assemble_paper().

    Campos recuperados por el forense de bytecode: engine, portfolio, tracker.

    - engine    : TradingEngine listo para ejecutar ciclos (run_once()).
    - portfolio : PortfolioService inyectado (misma instancia que recibió
                  el constructor — el root no crea estado propio).
    - tracker   : TradeTracker de ejecución (fills/órdenes), conectado vía
                  ``build_fill_sync``.
    - oms       : OMS del ciclo — expuesto para manage_open_orders (ADR-0029
                  paso 5), que corre como gate de reconciliación al inicio
                  de cada ciclo (execute_live.execute(), antes de run_once()).
    - transport : OrderTransport real (None en modo paper via assemble_paper,
                  que usa PaperExecutor sin transport). Solo assemble_live
                  con exchange_config construye un transport reconciliable.
    """

    engine: "TradingEngine"
    portfolio: "PortfolioService"
    tracker: "TradeTracker"
    oms: "OMS"
    transport: Optional["OrderTransport"] = None


# ---------------------------------------------------------------------------
# Mapeo de riesgo: AppConfig.risk -> trading.domain.risk.models.RiskConfig
# ---------------------------------------------------------------------------


def _map_risk_config(app_risk: "AppRiskConfig") -> RiskConfig:
    """Traduce ocm.config.schema.RiskConfig -> trading.domain.risk.models.RiskConfig.

    Ambos modelos comparten campos en position/stop_loss/drawdown/order —
    se copian 1:1. ``signal_filter.min_confidence`` NO existe en AppConfig.risk
    (gap real documentado): se resuelve en assemble_live()/assemble_paper()
    vía el parámetro opcional ``min_confidence`` del CLI, nunca inventando un
    valor aquí.
    """
    return RiskConfig(
        position=PositionConfig(
            max_position_pct=app_risk.position.max_position_pct,
            max_open_positions=app_risk.position.max_open_positions,
        ),
        stop_loss=StopLossConfig(
            enabled=app_risk.stop_loss.enabled,
            default_pct=app_risk.stop_loss.default_pct,
        ),
        drawdown=DrawdownConfig(
            max_daily_drawdown_pct=app_risk.drawdown.max_daily_drawdown_pct,
            max_total_drawdown_pct=app_risk.drawdown.max_total_drawdown_pct,
            halt_on_breach=app_risk.drawdown.halt_on_breach,
        ),
        order=OrderLimits(
            min_order_usd=app_risk.order.min_order_usd,
            max_order_usd=app_risk.order.max_order_usd,
        ),
    )


# ---------------------------------------------------------------------------
# Gold feature source — único contacto de trading con market_data (BC-50)
# ---------------------------------------------------------------------------


class _GoldFeatureSource:
    """Adapta GoldReader (market_data) al protocolo FeatureSource.

    Este módulo es el único de trading autorizado a importar market_data
    (BC-50, formaliza ADR-0004). El adapter vive aquí — no en trading/data/
    — para concentrar el acoplamiento en un archivo auditable.

    Reordena parámetros ((exchange, symbol, timeframe, market_type) ->
    (symbol, market_type, timeframe, exchange=)) y convierte errores de
    lectura en None (SafeOps: TradingEngine espera None/DataFrame vacío,
    no excepciones de datos). Imports lazy: sin catálogo Iceberg en CI.
    """

    def __init__(self, exchange: str) -> None:
        from market_data.adapters.outbound.storage.gold_reader import GoldReader

        self._reader = GoldReader(exchange=exchange)
        self._exchange = exchange
        self._log = logger.bind(component="GoldFeatureSource", exchange=exchange)

    def load_features(
        self,
        exchange: str,
        symbol: str,
        timeframe: str,
        market_type: str = "spot",
        **kwargs: Any,
    ) -> Optional[Any]:
        from market_data.domain.exceptions import DataNotFoundError, DataReadError

        exch = exchange or self._exchange
        try:
            return self._reader.load_features(
                symbol=symbol,
                market_type=market_type,
                timeframe=timeframe,
                exchange=exch,
            )
        except (DataNotFoundError, DataReadError) as exc:
            self._log.warning(
                "Sin datos Gold | {}/{}/{}/{} | {}",
                exch,
                symbol,
                market_type,
                timeframe,
                type(exc).__name__,
            )
            return None
        except Exception as exc:
            self._log.error(
                "Error leyendo Gold | {}/{}/{}/{} | {} — {}",
                exch,
                symbol,
                market_type,
                timeframe,
                type(exc).__name__,
                exc,
            )
            return None


# ---------------------------------------------------------------------------
# Transporte de órdenes — envío real al exchange (F3 / ADR-0016)
# Único contacto de trading con market_data (BC-50) además de GoldReader.
# ---------------------------------------------------------------------------


class _BybitTransport:
    """Adapta CCXTAdapter al port OrderTransport (submit + fetch_state + cancel).

    Vive aquí —no en trading.application— para concentrar el acoplamiento a
    market_data en un solo archivo auditable (BC-50, mismo criterio que
    _GoldFeatureSource). CCXTAdapter es async; el motor de ejecución es sync,
    así que cada operación se resuelve con un loop limpio vía asyncio.run y
    se cierra el adapter inmediatamente (SafeOps: sin clientes colgados).
    """

    def __init__(self, exchange_config: "ExchangeConfig") -> None:
        from market_data.adapters.outbound.exchange.ccxt_adapter import CCXTAdapter

        self._factory = lambda: CCXTAdapter(config=exchange_config)
        self._exchange = exchange_config.name.value
        self._log = logger.bind(
            component="BybitTransport",
            exchange=self._exchange,
        )

    def submit(
        self,
        symbol: str,
        side: str,
        qty: float,
        *,
        client_order_id: str,
    ) -> "OrderState":
        try:
            raw = run_ccxt_async(
                self._factory,
                lambda a: a.create_order(
                    symbol,
                    side,
                    amount=qty,
                    order_type="market",
                    client_order_id=client_order_id,
                ),
            )
        except Exception as exc:
            return OrderState(status=ExchangeOrderStatus.ERROR, error=f"{type(exc).__name__}: {exc}")
        return map_ccxt_order(raw)

    def fetch_state(self, exchange_order_id: str) -> "OrderState":
        try:
            raw = run_ccxt_async(self._factory, lambda a: a.fetch_order(exchange_order_id))
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            return OrderState(
                order_id=exchange_order_id,
                status=ExchangeOrderStatus.ERROR,
                error=error,
            )
        return map_ccxt_order(raw)

    def cancel(self, symbol: str, exchange_order_id: str) -> "OrderState":
        try:
            raw = run_ccxt_async(
                self._factory,
                lambda a: a.cancel_order(exchange_order_id, symbol=symbol),
            )
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            return OrderState(
                order_id=exchange_order_id,
                status=ExchangeOrderStatus.ERROR,
                error=error,
            )
        return map_ccxt_order(raw)

    def fetch_open_orders(self) -> list["OrderState"]:
        try:
            raw_list = run_ccxt_async(self._factory, lambda a: a.fetch_open_orders())
        except Exception as exc:
            self._log.warning(
                "fetch_open_orders fallo — reconciliacion no puede confirmar huerfanas | {}",
                exc,
            )
            return []
        return [map_ccxt_order(raw) for raw in raw_list]

    def close(self) -> None:
        return None

    def __repr__(self) -> str:
        return f"BybitTransport(exchange={self._exchange!r})"


def run_ccxt_async(factory: Callable[[], Any], op: Callable[[Any], Awaitable[Any]]) -> Any:
    """Ejecuta una operación CCXT asíncrona con adapter efímero en loop limpio.

    CCXTAdapter es async; el motor de ejecución es sync. Cada operación abre
    un loop nuevo (asyncio.run), conecta, opera y cierra — sin clientes
    colgados entre llamadas (SafeOps).
    """
    import asyncio

    async def _work() -> Any:
        adapter = factory()
        try:
            await adapter.connect()
            return await op(adapter)
        finally:
            try:
                await adapter.close()
            except Exception:
                pass

    return asyncio.run(_work())


def map_ccxt_order(raw: Any) -> "OrderState":
    """Mapea una orden cruda CCXT a OrderState de dominio.

    fees: CCXT reporta comisiones en ``fee`` (singular) o ``fees`` (lista).
    Se suma el coste de todas las entradas cuando estén disponibles; si el
    exchange no las reporta, fees=None (sin información de costes).
    """
    ccxt_status = raw.get("status")  # 'open' | 'closed' | 'canceled' | 'rejected'
    status = ExchangeOrderStatus.SUBMITTED
    if ccxt_status in ("closed", "filled"):
        status = ExchangeOrderStatus.FILLED
    elif ccxt_status in ("canceled", "cancelled"):
        status = ExchangeOrderStatus.CANCELLED
    elif ccxt_status in ("rejected", "expired"):
        status = ExchangeOrderStatus.REJECTED

    fees: Optional[float] = None
    fee_entry = raw.get("fee")
    if isinstance(fee_entry, dict) and fee_entry.get("cost") is not None:
        fees = float(fee_entry["cost"])
    elif isinstance(raw.get("fees"), list):
        costs = [float(f["cost"]) for f in raw["fees"] if isinstance(f, dict) and f.get("cost") is not None]
        if costs:
            fees = sum(costs)

    return OrderState(
        order_id=raw.get("id"),
        status=status,
        filled_qty=raw.get("filled"),
        fill_price=raw.get("average"),
        fees=fees,
    )


class TradingCompositionRoot:
    """Composition root de trading — ensambla el runtime, nunca lo ejecuta.

    Constructor angosto (ADR-0003): recibe los sub-configs sueltos, no
    AppConfig completo, para no forzar exchanges/pipeline dummy en callers
    puros (paper trading manual, scripts de investigación).

    Fail-Fast: trading y portfolio son obligatorios — sin config de negocio
    no hay estrategia/capital/exchange definidos, y sin portfolio inyectado
    el sync de posiciones (BC-43) no tiene dueño.
    """

    def __init__(
        self,
        trading: "TradingConfig",
        risk: Optional["AppRiskConfig"],
        portfolio: "PortfolioService",
        guard: Optional[ExecutionGuard] = None,
        rebalance_port: Optional["RebalancePort"] = None,
        freshness_port: Optional["FreshnessPort"] = None,
        stream_catalog: Optional[StreamIdentityCatalog] = None,
        ws_provider: Optional[StreamProvider] = None,
    ) -> None:
        if trading is None:
            raise ValueError(
                "TradingCompositionRoot: trading (TradingConfig) es obligatorio. "
                "Fail-Fast: sin config no hay estrategia, capital ni exchange definidos."
            )
        if portfolio is None:
            raise ValueError(
                "TradingCompositionRoot: portfolio (PortfolioService) es obligatorio. "
                "Inyectar el ya ensamblado por PortfolioCompositionRoot.assemble() "
                "(BC-43) — el root no construye stores propios."
            )
        if rebalance_port is None:
            raise ValueError(
                "TradingCompositionRoot: rebalance_port (RebalancePort) es obligatorio. "
                "ADR-0011: el caller (use case / CLI, no este root) decide e inyecta la "
                "implementación concreta (p. ej. RebalanceService()) — el root no "
                "construye dependencias de otro bounded context por su cuenta."
            )
        self._trading = trading
        self._risk = risk
        self._portfolio = portfolio
        self._guard = guard
        self._rebalance_port: "RebalancePort" = rebalance_port
        self._freshness_port: Optional["FreshnessPort"] = freshness_port
        # D-1: el catálogo es la AUTORIDAD del mapping (exchange, symbol) → stream_id.
        # Este root no construye identidades; solo las cablea.
        self._stream_catalog: Optional[StreamIdentityCatalog] = stream_catalog
        # D-3: proveedor WS declarado. Sin él, LIVE no se ensambla (startup gate).
        self._ws_provider: Optional[StreamProvider] = ws_provider

    def build_gold_data_source(self) -> FeatureSource:
        """Construye la FeatureSource real sobre GoldReader (Iceberg).

        Único punto de trading autorizado a importar market_data (BC-50).
        SafeOps: sin I/O en construcción — el catálogo Iceberg se abre en
        el primer load_features().
        """
        return _GoldFeatureSource(exchange=self._trading.exchange)

    # ------------------------------------------------------------------
    # Ensamblado
    # ------------------------------------------------------------------

    def assemble_live(
        self,
        *,
        min_confidence: Optional[float] = None,
        exchange_config: Optional["ExchangeConfig"] = None,
    ) -> TradingRuntime:
        """Ensambla TradingEngine + TradeTracker para live trading.

        Fail-Fast: guard y risk son obligatorios — sin kill switch ni límites
        explícitos no hay live trading con capital real. En modo live se exige
        ``exchange_config`` (credenciales) para construir el transporte real
        (ADR-0016: Bybit). Ensambla aquí mismo las dependencias internas
        (Strategy, RiskManager, LiveExecutor, OMS) — el root es el único punto
        de ensamblado (ADR-0003/ADR-0012).
        """
        from trading.adapters.outbound.live_executor import LiveExecutor
        from trading.adapters.outbound.paper_transport import PaperTransport
        from trading.analytics.trade_tracker import TradeTracker
        from trading.application.fill_sync import build_fill_sync
        from trading.application.oms import OMS
        from trading.engine import TradingEngine
        from trading.risk.manager import RiskManager
        from trading.strategies.registry import StrategyRegistry

        if self._guard is None:
            raise ValueError(
                "assemble_live: guard es obligatorio en live trading. "
                "Sin ExecutionGuard no hay kill switch para capital real."
            )
        if self._risk is None:
            raise ValueError(
                "assemble_live: risk (AppConfig.risk) es obligatorio en live trading. "
                "Los defaults de RiskConfig no son apropiados para capital real."
            )

        tracker = TradeTracker(exchange=self._trading.exchange, portfolio=self._portfolio)

        risk_config = self._resolve_risk_config(min_confidence)
        strategy = StrategyRegistry.get(self._trading.strategy_name)(**self._trading.strategy_cfg)
        risk_manager = RiskManager(
            config=risk_config,
            capital_usd=self._trading.capital_usd,
        )
        if exchange_config is not None:
            transport: OrderTransport = _BybitTransport(exchange_config)
        else:
            # Paper: mismo flujo orden→fill→reconciliación, sin I/O (ADR-0016).
            transport = PaperTransport()
        # Guard B-23: fail-closed — Promotion Rule (ADR-0017 §14). Defensa en
        # profundidad: protege contra degradación futura de PROVIDENCE (p. ej.
        # un payload que pase a ASSUMED sin revalidación), no corrige un fallo
        # actual — hoy Orders/Fills ya están en DOMAIN (promovido). Va antes
        # de IS_STUB porque es un gate independiente y más estricto: ni se
        # instancia el executor si la procedencia no está satisfecha.
        require_promoted("OrderFilledPayload", "OrderRejectedPayload")

        executor = LiveExecutor(
            capital_usd=self._trading.capital_usd,
            transport=transport,
            exchange=self._trading.exchange,
            market_type=self._trading.market_type,
            guard=self._guard,
        )
        if executor.IS_STUB:
            raise RuntimeError(  # Guard R1 / B-01: fail-closed (C3, Fase 0 2026-09-24)
                "assemble_live bloqueado: LiveExecutor es STUB (fail-closed). "
                "No se opera capital real con un executor simulado. "
                "Decisión C3 (Fase 0, 2026-09-24): IS_STUB = True hasta que la "
                "implementación real de `_submit` esté commiteada con tests y "
                "R9/R10 (ADR-0016) — objetivo Fase 9 del Plan Maestro."
            )
        # Startup gate de freshness — INDEPENDIENTE del execution gate del OMS
        # (ambos obligatorios en LIVE, D-3). Fail-closed: sin port/catálogo/
        # proveedor WS no se ensambla el runtime.
        freshness_enforcement = self._require_live_freshness_gate()
        oms = OMS(
            risk_manager=risk_manager,
            executor=executor,
            portfolio=self._portfolio,
            guard=self._guard,
            on_fill=build_fill_sync(tracker, self._portfolio),
            on_reject=None,
            freshness_enforcement=freshness_enforcement,
        )

        engine = TradingEngine(
            strategy=strategy,
            oms=oms,
            data_source=self.build_gold_data_source(),
            guard=self._guard,
            exchange=self._trading.exchange,
            market_type=self._trading.market_type,
            portfolio=self._portfolio,
            stop_loss=risk_config.stop_loss,
        )
        return TradingRuntime(
            engine=engine,
            portfolio=self._portfolio,
            tracker=tracker,
            oms=oms,
            transport=transport,
        )

    def assemble_paper(
        self,
        data_source: FeatureSource,
        *,
        min_confidence: Optional[float] = None,
    ) -> TradingRuntime:
        """Ensambla TradingEngine + TradeTracker para paper trading.

        Fail-Soft: sin risk explícito usa defaults de RiskConfig — paper no
        mueve capital real. ``data_source`` viene del caller (sintético en
        dry-run, real vía ``build_gold_data_source()`` si no). Ensambla aquí
        mismo las dependencias internas (Strategy, RiskManager, PaperExecutor,
        OMS) — el root es el único punto de ensamblado (ADR-0003/ADR-0012).
        """
        from trading.adapters.outbound.paper_executor import PaperExecutor
        from trading.analytics.trade_tracker import TradeTracker
        from trading.application.fill_sync import build_fill_sync
        from trading.application.oms import OMS
        from trading.engine import TradingEngine
        from trading.risk.manager import RiskManager
        from trading.strategies.registry import StrategyRegistry

        if data_source is None:
            raise ValueError(
                "assemble_paper: data_source es obligatorio. Sintético en dry-run, build_gold_data_source() si no."
            )

        tracker = TradeTracker(exchange=self._trading.exchange, portfolio=self._portfolio)

        risk_config = self._resolve_risk_config(min_confidence)
        strategy = StrategyRegistry.get(self._trading.strategy_name)(**self._trading.strategy_cfg)
        risk_manager = RiskManager(
            config=risk_config,
            capital_usd=self._trading.capital_usd,
        )
        executor = PaperExecutor(capital_usd=self._trading.capital_usd)
        oms = OMS(
            risk_manager=risk_manager,
            executor=executor,
            portfolio=self._portfolio,
            guard=self._guard,
            on_fill=build_fill_sync(tracker, self._portfolio),
            on_reject=None,
            freshness_enforcement=None,  # PAPER: contractual — ver OMS docstring
        )
        engine = TradingEngine(
            strategy=strategy,
            oms=oms,
            data_source=data_source,
            guard=self._guard,
            exchange=self._trading.exchange,
            market_type=self._trading.market_type,
            portfolio=self._portfolio,
            stop_loss=risk_config.stop_loss,
        )
        return TradingRuntime(
            engine=engine,
            portfolio=self._portfolio,
            tracker=tracker,
            oms=oms,
            transport=None,
        )

    def assemble_backtest(
        self,
        data_source: FeatureSource,
        fill_price: float,
        *,
        fees_pct: float = 0.0,
        slippage_pct: float = 0.0,
        min_confidence: Optional[float] = None,
    ) -> TradingRuntime:
        """Ensambla TradingEngine + TradeTracker para backtesting determinista."""
        from trading.adapters.outbound.backtest_transport import BacktestTransport
        from trading.adapters.outbound.live_executor import LiveExecutor
        from trading.analytics.trade_tracker import TradeTracker
        from trading.application.fill_sync import build_fill_sync
        from trading.application.oms import OMS
        from trading.engine import TradingEngine
        from trading.risk.manager import RiskManager
        from trading.strategies.registry import StrategyRegistry

        if data_source is None:
            raise ValueError("assemble_backtest: data_source es obligatorio.")

        tracker = TradeTracker(exchange=self._trading.exchange, portfolio=self._portfolio)
        risk_config = self._resolve_risk_config(min_confidence)
        strategy = StrategyRegistry.get(self._trading.strategy_name)(**self._trading.strategy_cfg)
        risk_manager = RiskManager(
            config=risk_config,
            capital_usd=self._trading.capital_usd,
        )

        transport = BacktestTransport(
            fill_price=fill_price, fees_pct=fees_pct, slippage_pct=slippage_pct
        )
        executor = LiveExecutor(
            capital_usd=self._trading.capital_usd,
            transport=transport,
            exchange=self._trading.exchange,
            market_type=self._trading.market_type,
            guard=self._guard,
        )

        oms = OMS(
            risk_manager=risk_manager,
            executor=executor,
            portfolio=self._portfolio,
            guard=self._guard,
            on_fill=build_fill_sync(tracker, self._portfolio),
            on_reject=None,
            freshness_enforcement=None,
        )
        engine = TradingEngine(
            strategy=strategy,
            oms=oms,
            data_source=data_source,
            guard=self._guard,
            exchange=self._trading.exchange,
            market_type=self._trading.market_type,
            portfolio=self._portfolio,
            stop_loss=risk_config.stop_loss,
        )
        return TradingRuntime(
            engine=engine,
            portfolio=self._portfolio,
            tracker=tracker,
            oms=oms,
            transport=transport,
        )

    def assemble_rebalance(
        self,
        targets: dict[str, float],
        *,
        trigger: str = "manual",
    ) -> list["RebalanceSignal"]:
        """Calcula señales de rebalanceo delegando en portfolio (ADR-0011).

        No ensambla un TradingRuntime — el rebalanceo es un cálculo puntual
        (state + targets -> señales), no un modo de ejecución continua como
        live/paper. TradingRuntime.engine (TradingEngine con strategy/OMS
        corriendo run_once()) no es la abstracción correcta para esto. Si
        las señales resultantes deben disparar órdenes, el caller las
        despacha usando el runtime ya ensamblado (assemble_live()/
        assemble_paper()), reutilizando el mismo OMS.

        El port (self._rebalance_port) se inyecta en el constructor —
        wiring único del composition root (ADR-0011); este método no
        conoce ni construye RebalanceService.

        Parameters
        ----------
        targets : dict symbol -> target_pct — pesos objetivo.
        trigger : razón del rebalanceo ("scheduled" | "drift" | "manual").

        Returns
        -------
        list[RebalanceSignal] — vacía si no hay ajustes o hay error
        (SafeOps, heredado de RebalanceService.rebalance()).

        Raises
        ------
        ValueError : si targets no son coherentes (validate_targets).
        """
        state = self._portfolio.snapshot()
        valid, error = self._rebalance_port.validate_targets(targets)
        if not valid:
            raise ValueError(f"assemble_rebalance: targets inválidos — {error}")

        return self._rebalance_port.rebalance(state, targets, trigger=trigger)

    # ------------------------------------------------------------------
    # Helpers privados
    # ------------------------------------------------------------------

    def _resolve_risk_config(self, min_confidence: Optional[float]) -> RiskConfig:
        """Resuelve el RiskConfig de dominio para el modo actual.

        Mapea AppConfig.risk si existe; si no, usa defaults (paper). Aplica
        el override de min_confidence del CLI sobre signal_filter — sin
        inventar un valor en _map_risk_config.
        """
        from trading.domain.risk.models import SignalFilterConfig

        risk_config = _map_risk_config(self._risk) if self._risk is not None else RiskConfig()
        if min_confidence is not None:
            risk_config = risk_config.model_copy(
                update={"signal_filter": SignalFilterConfig(min_confidence=min_confidence)}
            )
        return risk_config

    def __repr__(self) -> str:
        return (
            f"TradingCompositionRoot(strategy={self._trading.strategy_name!r}, "
            f"exchange={self._trading.exchange!r}, portfolio={type(self._portfolio).__name__})"
        )

    def build_freshness_consumer(self, exchange: str) -> Optional["FreshnessConsumerPort"]:
        """Consumidor de freshness (B-MD-001). F-02: adapter delega stream_id."""
        if self._freshness_port is None:
            return None

        class _FreshnessConsumerAdapter:
            def __init__(self, port: "FreshnessPort", exchange: str):
                self._port = port
                self._exchange = exchange

            def get_freshness(self, stream_id: str) -> "FreshnessSnapshot":
                return self._port.get_freshness(stream_id)

        return _FreshnessConsumerAdapter(self._freshness_port, exchange)

    def _resolve_stream_catalog(self) -> "StreamIdentityCatalog":
        """Catálogo (exchange, symbol): inyectado o derivado de strategy_cfg."""
        if self._stream_catalog is not None:
            return self._stream_catalog
        from shared.contracts.stream_identity import StreamIdentityCatalog

        cfg = getattr(self._trading, "strategy_cfg", None) or {}
        raw = cfg.get("symbols") or [cfg.get("symbol")]
        symbols = [str(s).strip() for s in raw if s]
        return StreamIdentityCatalog([(self._trading.exchange, s) for s in symbols])

    def _require_live_freshness_gate(self) -> "FreshnessEnforcement":
        """Startup gate LIVE (D-3) — fail-closed si falta cualquier eslabón."""
        from trading.application.freshness_enforcement import FreshnessEnforcement

        if self._freshness_port is None:
            raise RuntimeError(
                "assemble_live bloqueado: sin freshness consumer (FreshnessPort). "
                "LIVE exige certificar freshness pre-orden — fail-closed (D-3)."
            )
        catalog = self._resolve_stream_catalog()
        self._stream_catalog = catalog
        if len(catalog) == 0:
            raise RuntimeError(
                "assemble_live bloqueado: sin catálogo de identidad de stream "
                "(StreamIdentityCatalog ausente o vacío). Sin mapping "
                "exchange+symbol→stream_id no se puede certificar freshness — fail-closed (D-1/D-3)."
            )
        if self._ws_provider is None:
            raise RuntimeError(
                "assemble_live bloqueado: sin proveedor WS real (StreamProvider). "
                "LIVE no opera sobre un stream que no existe — fail-closed (D-3)."
            )

        # Identidad del proveedor: gramática ws:{exchange}:{symbol} (nunca se degrada)
        from shared.contracts.stream_identity import StreamIdentity, StreamIdentityError

        try:
            StreamIdentity.parse(self._ws_provider.source_id)
        except StreamIdentityError as exc:
            raise RuntimeError(
                f"assemble_live bloqueado: identidad de proveedor inválida ({self._ws_provider.source_id!r}). {exc}"
            ) from exc

        # Y el stream debe estar declarado en el catálogo (nunca se infiere)
        if not catalog.contains_stream_id(self._ws_provider.source_id):
            raise RuntimeError(
                f"assemble_live bloqueado: stream del proveedor "
                f"({self._ws_provider.source_id!r}) no declarado en catálogo — "
                f"fail-closed (D-1/D-3)."
            )

        consumer = self.build_freshness_consumer(self._trading.exchange)
        assert consumer is not None
        return FreshnessEnforcement(
            consumer=consumer,
            catalog=catalog,
            exchange=self._trading.exchange,
        )
