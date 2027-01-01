# ── Auditoría numérica: RuntimeWarning → error (opt-in por marker) ──────────
# Usar: @pytest.mark.filterwarnings("error::RuntimeWarning") en tests nuevos
# o pasar -W error::RuntimeWarning en CLI para auditar toda la suite.
# ─────────────────────────────────────────────────────────────────────────────
#
# Helper `assert_no_inf_nan` ELIMINADO (auditoría 2027-01-01): cero consumidores
# en el repo (grep global), no es fixture (descubrimiento de pytest no aplica),
# sin imports dinámicos. Si se necesita de nuevo, reconstruir con test propio.
