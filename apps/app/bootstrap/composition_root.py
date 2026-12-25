# -*- coding: utf-8 -*-
"""
apps/app/bootstrap/composition_root.py
======================================

Composition Root de nivel de aplicación para OCM.
Coordina el ensamblado de múltiples bounded contexts (Trading, Portfolio, Risk).

Responsabilidad
---------------
import types
- Recibir AppConfig y RunConfig (contratos tipados).
- Instanciar los Composition Roots especializados de cada paquete.
- Resolver las dependencias cruzadas entre paquetes (DI).
- Entregar un runtime listo para ser ejecutado por un Runner o Use Case.

DIP: El nivel de aplicación decide qué PortfolioService inyectar en Trading.
"""

from __future__ import annotations

import types
from typing import TYPE_CHECKING, Optional

from loguru import logger

if TYPE_CHECKING:
    from portfolio.bootstrap.composition_root import CompositionRoot as PortfolioCompositionRoot
    from trading.bootstrap.composition_root import TradingRuntime

    from ocm.config.schema import AppConfig, ExchangeConfig, RiskConfig, TradingConfig
    from ocm.runtime.run_config import RunConfig


class AppCompositionRoot:
    """Orquestador de composición de nivel superior."""

    def __init__(self, config: AppConfig, run_cfg: RunConfig):
        self.config = config
        self.run_cfg = run_cfg
        self._portfolio_root: Optional[PortfolioCompositionRoot] = None

    def assemble_live_trading(
        self,
        trading_cfg: TradingConfig,
        risk_cfg: RiskConfig,
        *,
        max_errors: int,
        min_confidence: float,
        capital_override: float,
        exchange_config: Optional[ExchangeConfig] = None,
    ) -> TradingRuntime:
        """Ensambla el runtime para live trading con dependencias reales."""
        from portfolio.bootstrap.composition_root import (
            CompositionRoot as PortfolioCompositionRoot,
        )
        from portfolio.services.rebalance_service import RebalanceService
        from trading.bootstrap.composition_root import TradingCompositionRoot

        from ocm.runtime.guard import ExecutionGuard

        # 1. Ensamblar Portfolio (BC-43) con override de capital (SafeOps)
        self._portfolio_root = PortfolioCompositionRoot.assemble(
            self.config, capital_usd_override=capital_override
        )

        # 2. Configurar el Guard (Kill Switch)
        guard = ExecutionGuard(max_errors=max_errors)

        # 3. Ensamblar Trading inyectando el Portfolio ya construido (DIP)
        root = TradingCompositionRoot(
            trading=trading_cfg,
            risk=risk_cfg,
            portfolio=self._portfolio_root.portfolio_service,
            guard=guard,
            rebalance_port=RebalanceService(),
        )

        return root.assemble_live(
            min_confidence=min_confidence,
            exchange_config=exchange_config,
        )

    def assemble_paper_trading(
        self,
        trading_cfg: TradingConfig,
        risk_cfg: RiskConfig,
        *,
        min_confidence: float,
        dry_run: bool = False,
    ) -> TradingRuntime:
        """Ensambla el runtime para paper trading (simulado)."""
        from portfolio.bootstrap.composition_root import (
            CompositionRoot as PortfolioCompositionRoot,
        )
        from portfolio.services.rebalance_service import RebalanceService
        from trading.bootstrap.composition_root import TradingCompositionRoot

        # 1. Ensamblar Portfolio (en paper usamos capital de config)
        self._portfolio_root = PortfolioCompositionRoot.assemble(self.config)

        # 2. Ensamblar Trading
        root = TradingCompositionRoot(
            trading=trading_cfg,
            risk=risk_cfg,
            portfolio=self._portfolio_root.portfolio_service,
            rebalance_port=RebalanceService(),
        )

        # 3. Resolver Data Source (Real o Sintético vía dry_run)
        data_source = root.build_gold_data_source()
        if dry_run:
            logger.info("Paper trading en modo DRY_RUN (datos sintéticos)")
            # Aquí se podría inyectar un SyntheticDataSource si existiera

        return root.assemble_paper(
            data_source=data_source,
            min_confidence=min_confidence,
        )

    def close(self) -> None:
        """Cierra todos los recursos orquestados."""
        if self._portfolio_root:
            try:
                self._portfolio_root.close()
                logger.debug("AppCompositionRoot: Portfolio cerrado")
            except Exception as exc:
                logger.warning("Error cerrando Portfolio en AppCompositionRoot | {}", exc)

    def __enter__(self) -> AppCompositionRoot:
        return self

    def __exit__(
        self,
        exc_type: Optional[type[BaseException]],
        exc_val: Optional[BaseException],
        exc_tb: Optional[types.TracebackType],
    ) -> None:
        self.close()
