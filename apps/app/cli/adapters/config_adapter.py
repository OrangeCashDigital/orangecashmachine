# -*- coding: utf-8 -*-
from __future__ import annotations

from typing import Tuple

from omegaconf import DictConfig

from ocm.config.hydra_loader import load_appconfig_from_hydra, resolve_explicit_env
from ocm.config.schema import AppConfig
from ocm.runtime.run_config import RunConfig


def load_system_config(cfg: DictConfig) -> Tuple[AppConfig, RunConfig]:
    """Carga y valida AppConfig y RunConfig independientemente de Hydra."""
    env = resolve_explicit_env(cfg)
    run_cfg = RunConfig.from_env(explicit_env=env)
    config = load_appconfig_from_hydra(cfg, env=run_cfg.env, run_id=run_cfg.run_id)
    return config, run_cfg
