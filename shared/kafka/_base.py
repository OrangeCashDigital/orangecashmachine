from abc import ABC


class KafkaAdapterBase(ABC):
    def _build_headers(self, cluster_id: str, version: str = "1.0") -> list[tuple[str, bytes]]:
        return [
            ("provenance", b"ocm-engine-1"),
            ("version", version.encode()),
            ("cluster_id", cluster_id.encode()),
        ]
