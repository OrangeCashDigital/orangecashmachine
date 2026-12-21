# Decisiones humanas pendientes — 2026-11-25

**Estado:** registro operativo, no normativo.  
**Autoridad:** `EXPLICIT HUMAN DECISION > ADR/CONTRACT > GOVERNANCE > REGISTRY > TRACKING > IMPLEMENTACIÓN` (Plan Maestro §2; `docs/governance/AUDIT_PROTOCOL.md` §B/§N; ADR-0046 H3-H5/H3-H7).  
**Límite:** este archivo no crea autoridad, no modifica `tracking.yaml` ni ADRs y no autoriza implementación. Solo ordena preguntas ya detectadas y evidencia su procedencia.

## 1. Clasificación operativa

### A — Ejecutable sin decisión humana nueva

- **H1:** `uv run ocm` verificado en vivo el 2026-11-26 → exit 0; `entrypoint.py:77-78` y `main.py:150` inyectan `factory`. No hay parche de runtime pendiente; queda endurecer el test de wiring.
- **#220:** cobertura `engine.py`/`risk/manager.py` cerrada en `7fbc521` / PR `#257`. No repetir.
- **B-60 + F-OCM-25:** cerrados en `9dce98e`; 9 referencias D19 históricas permitidas. No reabrir.

### B — Requiere decisión humana antes de tocar código, CI o norma

- `D-001` … `D-008` (definición original no localizada; ver §2).
- `B-21`, `B-47`, `B-54`, `B-59`, `B-61`.
- `F-OCM-01`, `F-OCM-15`, `F-OCM-23`, `F-OCM-24`, `F-OCM-26`.
- `D-RT-01` … `D-RT-04` ya registradas en `docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-11-25.md` §8; no duplicar.

### C — Bloqueado por gate, humanos-only o evidencia insuficiente

- `F-OCM-01`: `IMPLEMENTATION = NOT AUTHORIZED`, `GATE C: BLOCKED` (`ADR-0055-d-ocm-01-normative-authority-d19-d20b.md:209`; ADR-0057 §17.3).
- `B-MD-001` / ARCH-004 / ARCH-005: bloqueo gobernado; no implementar sin ADR y tracking (ver `docs/architecture/STATUS-ARCH-004-005.md`).
- Verificación de systemd, `docker exec`, `check_production_gates.py` y branch protection: human-only o entorno denegado (forensic 2026-11-25 §9).
- `push`, `commit --amend`, `gh pr create`, merge: human-only (`AGENTS.md`, R-GIT-3/R-GIT-4/R-GIT-5).

## 2. Fichas D-001..D-008

> **Regla de integridad:** no se encontraron definiciones textuales de `D-001`, `D-003`, `D-004`, `D-005`, `D-007` ni `D-008` en el repo ni en las sesiones recuperables. Se registran como `NO_LOCALIZADA`; no se les asigna tema por inferencia (ADR-0046 H3-H7: prohibición de autoridad por inferencia).

### D-001 — NO_LOCALIZADA

- **Pregunta:** pendiente de texto original del humano.
- **Opciones:** pendientes.
- **Consecuencias:** cualquier asignación automática sería invención de autoridad.
- **Evidencia:** búsqueda exacta `D-001` en `docs/` y repo → 0 coincidencias con ese ID (`B-MD-001` es un ID distinto).
- **Finding:** sin vínculo verificable.

### D-002 — Estado/sincronización (parcial)

- **Pregunta:** ¿cómo se sincronizan decisión humana, ADR y artefacto materializado?
- **Opciones:** pendientes de formulación humana.
- **Consecuencias:** ADR-0046 declara explícitamente que H3 **no** decide esta cuestión.
- **Evidencia:** `docs/architecture/decisions/ADR-0046-decision-records-materialization.md:190` — “D-002 (estado/sincronización) … permanecen pendientes”.
- **Finding:** ADR-0046 §Alcance y límites.

### D-003 — NO_LOCALIZADA

- **Pregunta:** pendiente de texto original del humano.
- **Opciones:** pendientes.
- **Consecuencias:** no se asigna tema por inferencia.
- **Evidencia:** búsqueda exacta `D-003` → 0 coincidencias.
- **Finding:** sin vínculo verificable.

### D-004 — NO_LOCALIZADA

- **Pregunta:** pendiente de texto original del humano.
- **Opciones:** pendientes.
- **Consecuencias:** no se asigna tema por inferencia.
- **Evidencia:** búsqueda exacta `D-004` → 0 coincidencias.
- **Finding:** sin vínculo verificable.

### D-005 — NO_LOCALIZADA

- **Pregunta:** pendiente de texto original del humano.
- **Opciones:** pendientes.
- **Consecuencias:** no se asigna tema por inferencia.
- **Evidencia:** búsqueda exacta `D-005` → 0 coincidencias.
- **Finding:** sin vínculo verificable.

### D-006 — Staged-port enforcement (parcial)

- **Pregunta:** ¿cómo se enforcean los staged ports gobernados?
- **Opciones:** pendientes de formulación humana; ADR-0044 propone registry + expiración.
- **Consecuencias:** ADR-0046 declara explícitamente que H3 **no** decide esta cuestión; M26/ARCH-006 siguen pendientes de autorización.
- **Evidencia:** `docs/architecture/decisions/ADR-0046-decision-records-materialization.md:190-191`; `policies/registry.yaml:23-28`; `docs/audits/AUDIT_OCM_pre-implementation-baseline_2026-09-28.md:78`.
- **Finding:** ADR-0046 §Alcance y límites.

### D-007 — NO_LOCALIZADA

- **Pregunta:** pendiente de texto original del humano.
- **Opciones:** pendientes.
- **Consecuencias:** no se asigna tema por inferencia.
- **Evidencia:** búsqueda exacta `D-007` → 0 coincidencias.
- **Finding:** sin vínculo verificable.

### D-008 — NO_LOCALIZADA

- **Pregunta:** pendiente de texto original del humano.
- **Opciones:** pendientes.
- **Consecuencias:** no se asigna tema por inferencia.
- **Evidencia:** búsqueda exacta `D-008` → 0 coincidencias.
- **Finding:** sin vínculo verificable.

## 3. Fichas B/F pendientes

### B-21 — Contrato `RiskGate` vs `RiskManager`

- **Pregunta:** ¿alinear `RiskGate.evaluate()` con `RiskManager.validate()` o eliminar el protocol muerto?
- **Opciones:** A) alinear a `RiskDecision`; B) eliminar `RiskGate`.
- **Consecuencias:** A mantiene contrato compartido; B reduce superficie pero elimina un port público.
- **Evidencia:** `docs/plans/tracking.yaml:2318-2356`; `shared/contracts/boundaries.py:86-106`; `packages/trading/execution/oms.py:134,250`.
- **Finding:** B-21 / H-17.

### B-47 — Reglas de complejidad/duplicación

- **Pregunta:** ¿activar `C901`, `PLR`, `SIM`, `DUP` en Ruff o adoptar herramienta complementaria?
- **Opciones:** A) activar reglas en Ruff; B) evaluar vulture/SonarQube; C) combinación.
- **Consecuencias:** A aumenta deuda a corregir en el repo; B añade herramienta y rama de gobernanza.
- **Evidencia:** `docs/plans/tracking.yaml:2566-2594` registra `select = ["E","F","I"]`; estado actual verificado `pyproject.toml:217 select = ["E","F","I","C901","PLR","SIM"]` — `DUP` sigue ausente. Comando propuesto en tracking: `uv run ruff check . --select E,F,I,C901,PLR,SIM,DUP`.
- **Finding:** B-47 / F-PLA-01.

### B-54 — Formalización de AST Guards

- **Pregunta:** ¿formalizar R11..R16 como política con Rule ID, scope, severidad, owner, evidencia, waiver/expiración y estado?
- **Opciones:** A) policy formal con ADR; B) dejar como guards técnicos sin estatus normativo.
- **Consecuencias:** A crea capa de gobernanza verificable; B mantiene deuda de trazabilidad.
- **Evidencia:** `docs/plans/tracking.yaml:2960-2989`; `scripts/audit_validator.py` M21..M25; `policies/`.
- **Finding:** B-54 / F-PLC-04.

### B-59 — Ciclo de vida de streaming

- **Pregunta:** ¿verificar/activar `ocm-streaming.service` o declarar modelo alternativo (Docker `restart: unless-stopped`)?
- **Opciones:** A) systemd + drill de reinicio; B) declarar fuera de alcance productivo; C) docker lifecycle.
- **Consecuencias:** A exige configuración válida y evidencia `systemctl`; B/C cambian alcance operativo declarado.
- **Evidencia:** `docs/plans/tracking.yaml:3230-3249`; ADR-0022:323; forensic 2026-11-25 D-RT-01 / §9.1.
- **Finding:** B-59 / F-PL-11.

### B-61 — Migración `pyarrow`

- **Pregunta:** ¿cuándo migrar `19.0.1 → 23.0.1` y retirar el ignore de CI?
- **Opciones:** A) ventana de testing ahora; B) mantener risk-accept ADR-0056.
- **Consecuencias:** A cierra PYSEC-2026-113; B conserva riesgo aceptado documentado.
- **Evidencia:** `docs/plans/tracking.yaml:3323-3331`; ADR-0056; `uv.lock` acoplado a `pyarrow>=17.0,<27.0`.
- **Finding:** B-61 / PYSEC-2026-113.

### F-OCM-01 — Contradicción D19/D20b

- **Pregunta:** ¿cómo se cierra la contradicción C1–C4 entre ADR-0049/0055/0057 y fuentes subordinadas?
- **Opciones:** A) ratificar precedencia de ADR-0055; B) abrir nuevo ADR humano; C) mantener `AMBIGUO`.
- **Consecuencias:** `IMPLEMENTATION = NOT AUTHORIZED` y `GATE C BLOCKED` se mantienen hasta decisión humana; no se puede implementar D20b.
- **Evidencia:** `docs/plans/tracking.yaml:3859-3898`; `docs/architecture/decisions/ADR-0055-d-ocm-01-normative-authority-d19-d20b.md:209`; ADR-0057 §17.3/§17.4; `docs/audits/AUDIT_OCM_high-impact-improvements_2026-10-07.md` §F-OCM-01.
- **Finding:** F-OCM-01 (CRÍTICA).

### F-OCM-15 — Vocabulario de señales

- **Pregunta:** ¿migrar `SignalProtocol` a contrato inmutable o mantener el `cast`/ignore preexistente?
- **Opciones:** A) migración del vocabulario; B) diferir fuera de L13; C) eliminar el protocol.
- **Consecuencias:** A resuelve mismatch estructural; B conserva `cast` en `engine.py:211,318` e ignore en `oms.py:256`.
- **Evidencia:** `docs/plans/tracking.yaml:3372-3389`; `shared/contracts/boundaries.py:61`; `shared/types/signal.py:39`.
- **Finding:** F-OCM-15.

### F-OCM-23 — Actionlint / node20 deprecated

- **Pregunta:** ¿bump a releases node24 o `-ignore` dirigido para runtime `node20`?
- **Opciones:** A) `upload-artifact@v7`, `checkout@v7` y verificar actions Docker; B) ignore documentado.
- **Consecuencias:** A pone Actionlint en verde; B deja check rojo no-required. Toda edición de `ocm-ci.yml` exige re-attest de `policies/evidence.json`.
- **Evidencia:** `docs/plans/tracking.yaml:3659-3710`; `docs/audits/AUDIT_OCM_ci-gate-gap_2026-10-16.md`; run `38918051643`.
- **Finding:** F-OCM-23.

### F-OCM-24 — Cobertura del policy-gate-evidence

- **Pregunta:** ¿verificar los 7 archivos atestados o retirar del attest los 2 no verificados?
- **Opciones:** A) ampliar job a 7 hashes; B) reducir attest a 5.
- **Consecuencias:** A cierra el gap sin perder atestación; B reduce superficie pero elimina cobertura declarada.
- **Evidencia:** `docs/plans/tracking.yaml:3711-3757`; `policies/evidence.json:6-13`; `.github/workflows/ocm-ci.yml:509-554`.
- **Finding:** F-OCM-24.

### F-OCM-26 — Rescate de 20 ficheros desde `4ad03eba`

- **Pregunta:** ¿autorizar `chore/d19-code-rescue` adaptando 20 ficheros a los gates L13?
- **Opciones:** A) rescate completo; B) rescate parcial; C) cerrar como no aplicable.
- **Consecuencias:** A puede reactivar contratos D19 sin cambiar semántica; B/C dejan contratos exigentes sin materialización.
- **Evidencia:** `docs/plans/tracking.yaml:3809-3858`; `git diff --name-status --diff-filter=A main 4ad03eba`; ADR-0049/0057.
- **Finding:** F-OCM-26.

## 4. No duplicar

- `#220`: `7fbc521` / PR `#257` (coverage `engine.py` + `risk/manager.py`).
- `B-60` / `F-OCM-25`: `9dce98e`.
- `D-RT-01..04`: `docs/audits/AUDIT_OCM_FORENSIC_COMPLIANCE_2026-11-25.md` §8.
- `D-ARC-1..3`: `docs/audits/AUDIT_OCM_ARCH_INVESTIGATION_SUBMITTED_ORPHAN_2026-08-18.md`.

## 5. Estado de verificación

- `uv run ocm` (2026-11-26): exit 0; run_id `8932e3bc520d477cb487`; `PipelineOrchestrator.run OK` para bybit y kucoin; `dry_run=True`; wiring con factory confirmado en vivo.
- No se ejecutó `uv run ocm --cfg job` (prohibido: imprime secretos).
- No se modificaron `tracking.yaml`, ADRs, CI ni `policies/evidence.json`.
