import threading

from trading.domain.risk.models import RiskConfig
from trading.risk.manager import RiskManager

from shared.contracts.boundaries import BalanceSnapshot


class _FakeBalancePort:
    def __init__(self, available: float = 1000.0):
        self._available = available

    def get_balance(self, currency: str = "USDT") -> BalanceSnapshot:
        return BalanceSnapshot(
            currency="USDT",
            total=self._available,
            available_operational=self._available,
            locked=0.0,
            unrealised_pnl=0.0,
            read_at_ms=0,
            source="test",
        )


def test_state_exposure_deadlock():
    # El deadlock ocurre si state() adquiere self._lock
    # y luego llama a exposure_usd() que intenta adquirir self._lock de nuevo
    # dado que threading.Lock no es reentrante.
    risk = RiskManager(config=RiskConfig(), balance_port=_FakeBalancePort())
    risk.record_position("BTC/USDT", 1.0, 50000.0)

    # Ejecutamos state() en un hilo para verificar que no bloquee para siempre
    def call_state():
        return risk.state()

    t = threading.Thread(target=call_state)
    t.start()
    t.join(timeout=2.0)

    assert not t.is_alive(), "Deadlock detectado: state() no retornó en 2s"


def test_concurrent_access():
    risk = RiskManager(config=RiskConfig(), balance_port=_FakeBalancePort())
    risk.record_position("BTC/USDT", 1.0, 50000.0)

    def updater():
        for _ in range(100):
            risk.record_position("BTC/USDT", 1.0, 50000.0)

    def reader():
        for _ in range(100):
            risk.state()

    threads = [threading.Thread(target=updater) for _ in range(5)] + [threading.Thread(target=reader) for _ in range(5)]

    for t in threads:
        t.start()
    for t in threads:
        t.join()
