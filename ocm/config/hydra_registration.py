# -*- coding: utf-8 -*-
"""
ocm.config.hydra_registration
=============================

Registro de Structured Configs en Hydra ConfigStore.

Encapsula hydra en ocm.config (BC-51: hydra/omegaconf confinados a
ocm.config, no a apps/app/*).
"""

from __future__ import annotations


def register_structured_configs() -> None:
    """Registra las Structured Configs de OCM en Hydra ConfigStore.

    Debe llamarse ANTES de @hydra.main.
    """
    from hydra.core.config_store import ConfigStore

    from ocm.config.structured import (
        HistoricalConfig,
        ObservabilityConfig,
        PipelineConfig,
        ResampleConfig,
    )

    cs = ConfigStore.instance()
    cs.store(group="pipeline", name="schema", node=PipelineConfig)
    cs.store(group="pipeline/historical", name="schema", node=HistoricalConfig)
    cs.store(group="pipeline/resample", name="schema", node=ResampleConfig)
    cs.store(group="observability", name="schema", node=ObservabilityConfig)
