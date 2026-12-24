# -*- coding: utf-8 -*-
"""
apps/app/cli/core/bootstrap.py
==============================

Bootstrap centralizado para OCM CLI.
Encapsula la configuración de Hydra, logging y observabilidad para
evitar la duplicación de lógica en cada entrypoint.
"""

from __future__ import annotations

import signal
from typing import TYPE_CHECKING

from loguru import logger

from ocm.observability import configure_logging, init_tracing
from ocm.observability.metrics_runtime import init_metrics_runtime

if TYPE_CHECKING:
    from ocm.config.schema import AppConfig
    from ocm.observability.config import LoggingConfig


def register_structured_configs() -> None:
    """Registra Structured Configs (BC-51: delegado a ocm.config)."""
    from ocm.config.hydra_registration import register_structured_configs as _impl

    _impl()


def setup_cli_logging(*, debug: bool, color: str) -> None:
    """Configura la consola CLI (R14/H8: delegado a _bootstrap)."""
    from app.cli._bootstrap import setup_logging

    setup_logging(debug=debug, color=color)


def setup_observability(config: AppConfig, *, validate_only: bool = False) -> None:
    """Inicializa MetricsRuntime + TracingRuntime de forma fail-soft."""
    try:
        init_metrics_runtime(config, validate_only=validate_only)
    except Exception as exc:
        logger.warning("observability_init_failed", error=str(exc))

    try:
        init_tracing(config, validate_only=validate_only)
    except Exception as exc:
        logger.warning("tracing_init_failed", error=str(exc))


def configure_cli_logging(logging_config: LoggingConfig, env: str, debug: bool, run_id: str) -> None:
    """Aplica la configuración de logging de AppConfig."""
    try:
        configure_logging(
            logging_config,
            env=env,
            debug=debug,
            run_id=run_id,
        )
    except Exception as exc:
        logger.warning("logging_configure_failed", error=str(exc))


def install_signal_handlers(mode: str = "batch") -> None:
    """Instala handlers de señales según el modo de ejecución.

    Modes:
        - batch: Traduce SIGTERM a KeyboardInterrupt (para asyncio.run).
        - service: Traduce SIGTERM a SystemExit(1).
    """
    if mode == "batch":

        def _raise_keyboard_interrupt(signum: int, _frame: object) -> None:
            raise KeyboardInterrupt

        signal.signal(signal.SIGTERM, _raise_keyboard_interrupt)
    else:

        def _raise_system_exit(signum: int, _frame: object) -> None:
            raise SystemExit(1)

        signal.signal(signal.SIGTERM, _raise_system_exit)
