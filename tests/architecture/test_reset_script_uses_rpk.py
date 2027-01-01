# -*- coding: utf-8 -*-
"""
tests/architecture/test_reset_script_uses_rpk.py
=================================================

Guard de regresión (MSG-08, ADR-0067 Lote 1): el broker de OCM es Redpanda
(Kafka-API compatible). La imagen `docker.redpanda.com/redpandadata/redpanda`
NO incluye las CLIs de Apache Kafka (`kafka-topics`, `kafka-console-*`);
su equivalente es `rpk`.

`scripts/reset_kafka_test_topic.sh` estaba roto desde la migración porque
ejecutaba `kafka-topics` dentro del contenedor. Este test estático impide
la regresión sin necesidad de levantar Docker (el defecto era determinista:
"executable file not found in $PATH").

Adicionalmente verifica la coherencia con docker-compose.yml: si
REDPANDA_AUTO_CREATE_TOPICS_ENABLED=false, el script DEBE recrear el tópico
explícitamente tras el borrado (no puede depender del auto-create).
"""

from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent.parent

RESET_SCRIPT = ROOT / "scripts" / "reset_kafka_test_topic.sh"
COMPOSE = ROOT / "docker-compose.yml"

# CLIs de Apache Kafka inexistentes en la imagen Redpanda.
_APACHE_KAFKA_CLIS = ("kafka-topics", "kafka-configs", "kafka-console-producer", "kafka-console-consumer")


def test_reset_script_exists() -> None:
    assert RESET_SCRIPT.exists(), "scripts/reset_kafka_test_topic.sh debe existir"


def test_reset_script_does_not_use_apache_kafka_clis() -> None:
    text = RESET_SCRIPT.read_text(encoding="utf-8")
    # Ignorar comentarios: solo nos importan las líneas ejecutables.
    executable_lines = [ln for ln in text.splitlines() if not ln.lstrip().startswith("#")]
    body = "\n".join(executable_lines)
    for cli in _APACHE_KAFKA_CLIS:
        assert cli not in body, (
            f"El script ejecuta `{cli}`, inexistente en la imagen Redpanda — "
            "usar `rpk` (MSG-08 / ADR-0067 Lote 1)"
        )


def test_reset_script_uses_rpk() -> None:
    text = RESET_SCRIPT.read_text(encoding="utf-8")
    assert "rpk topic" in text, "El script debe operar el broker vía `rpk topic` (Redpanda)"


def test_reset_script_recreates_topic_when_auto_create_disabled() -> None:
    """Si el compose desactiva auto-create, el script debe recrear el tópico."""
    compose = yaml.safe_load(COMPOSE.read_text())
    kafka_env = compose["services"]["kafka"].get("environment", {})
    auto_create_disabled = str(kafka_env.get("REDPANDA_AUTO_CREATE_TOPICS_ENABLED", "")).lower() == "false"
    if not auto_create_disabled:
        return  # premisa no aplica
    text = RESET_SCRIPT.read_text(encoding="utf-8")
    assert "rpk topic create" in text, (
        "REDPANDA_AUTO_CREATE_TOPICS_ENABLED=false en compose: el script debe "
        "recrear el tópico explícitamente tras el borrado (no depender de auto-create)"
    )