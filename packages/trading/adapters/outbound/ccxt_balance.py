from typing import Any, Dict

from shared.contracts.boundaries import BalancePort


class CCXTBalanceAdapter(BalancePort):
    def __init__(self, adapter: Any) -> None:
        self._adapter = adapter

    async def fetch_balance(self) -> Dict[str, float]:
        client = await self._adapter._get_client()
        balance = await client.fetch_balance()
        return {
            k: float(v)
            for k, v in balance.get("free", {}).items()
            if isinstance(v, (int, float))
        }
