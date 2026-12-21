"""ExecutionGuard satisface ExecutionGuardPort (ADR-0063)."""

from ocm.runtime.guard import ExecutionGuard
from shared.contracts.boundaries import ExecutionGuardPort


def test_execution_guard_satisface_el_puerto() -> None:
    assert isinstance(ExecutionGuard(max_errors=3), ExecutionGuardPort)
