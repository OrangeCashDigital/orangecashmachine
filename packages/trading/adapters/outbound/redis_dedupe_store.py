# -*- coding: utf-8 -*-
"""
trading/adapters/outbound/redis_dedupe_store.py
===============================================

RedisDedupeStore — implementación Redis de DedupeStorePort.

Responsabilidad
---------------
Persistir IDs de eventos para deduplicación entre reinicios.

Diseño
------
- Clave: ocm:dedupe:{namespace}:{key}
- TTL: configurable (para evitar que Redis crezca infinitamente)
"""

from __future__ import annotations

from typing import Any, Optional

from loguru import logger


class RedisDedupeStore:
    """Implementación Redis de DedupeStorePort."""

    def __init__(self, redis_client: Any, namespace: str) -> None:
        self._redis = redis_client
        self._namespace = namespace
        self._log = logger.bind(component="RedisDedupeStore", namespace=namespace)

    def _key(self, key: str) -> str:
        return f"ocm:dedupe:{self._namespace}:{key}"

    def try_claim(self, key: str, token: str, lease_seconds: int) -> bool:
        """
        Atómico SET NX EX para reclamar propiedad.
        Estado: 'processing:{token}'
        """
        rkey = self._key(key)
        val = f"processing:{token}"
        # Lua: set si no existe, o si existe y está expirado (implícito en set con nx=true)
        # Lua: si ya existe, devolver false.
        script = """
        local current = redis.call('get', KEYS[1])
        if not current then
            redis.call('set', KEYS[1], ARGV[1], 'EX', ARGV[2])
            return 1
        end
        return 0
        """
        try:
            res = self._redis.eval(script, 1, rkey, val, lease_seconds)
            return bool(res)
        except Exception as exc:
            self._log.error("try_claim error | key={} {}", key, exc)
            raise

    def confirm_processed(self, key: str, token: str, ttl_seconds: int) -> bool:
        """Marca como 'processed' solo si el token coincide. Atómico vía Lua."""
        rkey = self._key(key)
        expected = f"processing:{token}"
        script = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('set', KEYS[1], 'processed', 'EX', ARGV[2])
        else
            return 0
        end
        """
        try:
            res = self._redis.eval(script, 1, rkey, expected, ttl_seconds)
            return bool(res)
        except Exception as exc:
            self._log.error("confirm_processed error | key={} {}", key, exc)
            raise

    def release_claim(self, key: str, token: str) -> None:
        """Borra la reclamación solo si el token coincide. Atómico vía Lua."""
        rkey = self._key(key)
        expected = f"processing:{token}"
        script = """
        if redis.call('get', KEYS[1]) == ARGV[1] then
            return redis.call('del', KEYS[1])
        else
            return 0
        end
        """
        try:
            self._redis.eval(script, 1, rkey, expected)
        except Exception as exc:
            self._log.warning("release_claim error | key={} {}", key, exc)

    def set_raw(self, key: str, value: str, ttl_seconds: int) -> None:
        """Persiste valor con TTL."""
        try:
            self._redis.set(self._key(key), value, ex=ttl_seconds if ttl_seconds > 0 else None)
        except Exception as exc:
            self._log.warning("set_raw error | key={} {}", key, exc)

    def get_raw(self, key: str) -> Optional[str]:
        """Recupera valor desde Redis."""
        try:
            val = self._redis.get(self._key(key))
            return val.decode("utf-8") if isinstance(val, bytes) else val
        except Exception as exc:
            self._log.warning("get_raw error | key={} {}", key, exc)
            return None
