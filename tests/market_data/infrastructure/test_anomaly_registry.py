# -*- coding: utf-8 -*-
"""
tests/market_data/infrastructure/test_anomaly_registry.py
==========================================================

Tests de AnomalyRegistry (SQLite) — registro persistente de anomalías de
calidad, consumidor real vía AnomalyRegistryPort (quality pipeline y
pipeline_factory/Composition Root).

Comportamiento verificado (contrato SafeOps del puerto):
- is_new: primera vez True (y registra), repeticiones False (incrementa count);
- normalización de reason: "price_outliers_mad (n=3)" ≡ "price_outliers_mad";
- persistencia entre reinicios de proceso (warm cache desde SQLite);
- stats: conteos y cotas temporales first_seen/last_seen;
- clear() (sólo L1) vs wipe() (L1 + DB) — semánticas distintas y fijadas;
- fail-soft: caída de SQLite NO se propaga al caller (ni en escritura ni en
  stats); el cache L1 sigue deduplicando durante la caída;
- contrato de puerto: la implementación concreta y el Null Object de
  aplicación satisfacen AnomalyRegistryPort (runtime_checkable).

Aislamiento: DB en tmp_path por test. El singleton de módulo
(`default_registry`) se crea al importar el módulo de producción — comportamiento
preexistente (gitignored, data/quality/); estos tests nunca lo usan.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest
from market_data.application.quality.pipeline import _NullAnomalyRegistry
from market_data.infrastructure.quality.anomaly_registry import AnomalyRegistry
from market_data.ports.outbound.anomaly_registry import AnomalyRegistryPort

KEY = ("bybit", "BTC/USDT", "1m", "price_outliers_mad")


@pytest.fixture
def registry(tmp_path: Path) -> AnomalyRegistry:
    return AnomalyRegistry(db_path=tmp_path / "quality" / "anomaly_registry.db")


class TestIsNewDedupSemantics:
    def test_first_sight_is_new_and_repeat_is_not(self, registry):
        assert registry.is_new(*KEY) is True
        assert registry.is_new(*KEY) is False

    def test_reason_with_count_suffix_is_grouped_with_bare_reason(self, registry):
        # "price_outliers_mad (n=3)" → key "price_outliers_mad": misma anomalía.
        assert registry.is_new("bybit", "BTC/USDT", "1m", "price_outliers_mad (n=3)") is True
        assert registry.is_new("bybit", "BTC/USDT", "1m", "price_outliers_mad") is False

    def test_distinct_keys_are_independent(self, registry):
        assert registry.is_new(*KEY) is True
        assert registry.is_new("bybit", "ETH/USDT", "1m", "price_outliers_mad") is True
        assert registry.is_new("bybit", "BTC/USDT", "5m", "price_outliers_mad") is True


class TestPersistenceAcrossRestarts:
    def test_new_instance_warms_cache_from_sqlite(self, registry, tmp_path):
        db = tmp_path / "quality" / "anomaly_registry.db"
        assert AnomalyRegistry(db_path=db).is_new(*KEY) is True
        # Reinicio de proceso: nueva instancia, mismo fichero → ya conocida.
        assert AnomalyRegistry(db_path=db).is_new(*KEY) is False


class TestStats:
    def test_stats_reports_count_and_time_bounds(self, registry):
        registry.is_new(*KEY)
        registry.is_new(*KEY)
        rows = registry.stats()
        assert len(rows) == 1
        row = rows[0]
        assert (row["exchange"], row["symbol"], row["timeframe"], row["reason_key"]) == KEY
        assert row["count"] == 2
        assert row["first_seen"] <= row["last_seen"]

    def test_stats_is_empty_for_fresh_registry(self, registry):
        assert registry.stats() == []


class TestClearVsWipe:
    def test_clear_resets_only_l1_cache_and_db_history_survives(self, registry):
        assert registry.is_new(*KEY) is True
        registry.clear()
        # L1 vacío → la anomalía se "vuelve a ver" como nuevo…
        assert registry.is_new(*KEY) is True
        # …pero la DB conserva el historial: el count sigue acumulándose.
        rows = registry.stats()
        assert rows[0]["count"] == 2

    def test_wipe_clears_db_and_cache(self, registry):
        registry.is_new(*KEY)
        registry.wipe()
        assert registry.stats() == []
        assert registry.is_new(*KEY) is True


class TestFailSoftSafeOps:
    def test_write_failure_does_not_propagate_and_cache_keeps_deduping(self, registry, monkeypatch):
        def _boom() -> sqlite3.Connection:
            raise sqlite3.OperationalError("disk I/O error")

        monkeypatch.setattr(registry, "_connect", _boom)
        # Escritura caída: is_new debe seguir funcionando vía cache L1.
        assert registry.is_new(*KEY) is True
        assert registry.is_new(*KEY) is False

    def test_stats_failure_returns_empty_list(self, registry, monkeypatch):
        def _boom() -> sqlite3.Connection:
            raise sqlite3.OperationalError("disk I/O error")

        monkeypatch.setattr(registry, "_connect", _boom)
        assert registry.stats() == []


class TestPortContract:
    """AnomalyRegistryPort es runtime_checkable — implementations reales."""

    def test_sqlite_implementation_satisfies_port(self, registry):
        assert isinstance(registry, AnomalyRegistryPort)

    def test_null_object_satisfies_port(self):
        assert isinstance(_NullAnomalyRegistry(), AnomalyRegistryPort)

    def test_null_object_semantics_are_fail_soft(self):
        null = _NullAnomalyRegistry()
        assert null.is_new(*KEY) is True  # toda anomalía es "nueva" (no persiste)
        assert null.stats() == []
        assert null.wipe() is None  # no-op

    def test_arbitrary_object_does_not_satisfy_port(self):
        assert not isinstance(object(), AnomalyRegistryPort)
