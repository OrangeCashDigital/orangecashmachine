# Gobernanza de arquitectura — OrangeCashMachine

Fase 0: preservación de conocimiento. SSOT de reglas sobre cómo se
documenta, respalda y decide arquitectura en OCM.

## 1. Archivos y artefactos críticos

- architecture_linter/importlinter.toml
- **/bootstrap/composition_root.py de cada bounded context
- ocm/config/schema.py
- shared/contracts/boundaries.py
- docs/architecture/decisions/
- docs/architecture/recovered/

Regla dura: ningún archivo bajo **/bootstrap/ se considera terminado
hasta estar committeado a git.

## 2. Cuándo un cambio requiere ADR

- Cambiar la firma del constructor de cualquier Composition Root.
- Agregar o eliminar un contrato de architecture_linter/importlinter.toml.
- Cambiar quién es dueño de un estado mutable compartido.
- Documentar y posponer deuda técnica en vez de resolverla ya.

No requiere ADR: bugfixes, refactors internos sin cambio de contrato
público, cambios de test.

## 3. Sistema de ADR

- Ubicación: docs/architecture/decisions/ADR-NNNN-titulo-slug.md
- Template: docs/architecture/decisions/ADR-template.md
- Numeración secuencial, nunca se reutiliza un número eliminado.

## 4. Documentación de recuperaciones forenses

1. Backup inmediato fuera del working tree antes de tocar nada.
2. Documento con secciones separadas: evidencia objetiva, comparación
   con estado actual, decisiones de arquitectura.
3. No se reconstruye código roto solo para completar lo perdido.

## 5. Backups

Cualquier artefacto irremplazable se respalda fuera del repo git antes
de cualquier otra acción. Los backups no reemplazan el commit a git.

## 6. Inventario de activos arquitectónicos

Ver docs/architecture/INVENTORY.md (pendiente de crear): bounded
contexts, composition roots, ports, adapters, contratos BC-NN activos.

## 7. Estructura real por bounded context (equivalencia de capas)

Auditoría verificada por estructura de carpetas (paso 2, Fase 0). Ver
ADR-0007 para la decisión de no forzar naming uniforme.

| Bounded context | domain | ports | adapters | application/services | bootstrap | Estado |
|---|---|---|---|---|---|---|
| market_data | domain/ | ports/ | adapters/ | application/ | infrastructure/bootstrap/ | Completo (naming propio) |
| portfolio | models/ | ports/ | infra/ | services/ | bootstrap/ | Completo (naming propio) |
| trading | ninguno (naming propio: analytics/, execution/, risk/, strategies/, data/) | | | bootstrap/ | En desarrollo — capas execution/, risk/, strategies/, analytics/, data/ + composition_root |

Regla derivada: cualquier bounded context nuevo, o `trading` al
reconstruirse, debe implementar las cinco capas explícitamente
(domain/ports/adapters/services|application/bootstrap), no
necesariamente con esos nombres literales, pero sí con la separación
de responsabilidades que representan.

## 8. Gobernanza automatizada (ADR-0010)

La arquitectura del kernel no solo se documenta: se hace cumplir en
CI y en el commit local. Ver ADR-0010 para la decisión completa.

### Gates de CI (`.github/workflows/ocm-ci.yml`)

- `architecture` (import-linter, 54 contratos) — fail-fast, bloquea el merge si un BC-NN se rompe.
- `quality` — ruff check, ruff format, mypy . (todo el código de producción, no solo shared/), SSOT literales, pip-audit.

### Scripts de gobernanza (`scripts/`)

- `check_ssot_enums.py` — verifica que los literales de dominio (OrderSide, PositionSide,
  SignalDirection, DataSource) solo se definan en `shared/enums.py`. Falla en CI si se duplica.
- `metrics_report.py` — genera un `metrics.json` de salud (contratos KEPT/BROKEN, errores mypy,
  tests passed, vulnerabilidades). En CI se sube como artifact, no se commitea.

### Contratos del kernel (shared)

BC-01 (dependency-free) · BC-32 (SSOT del bus) · BC-33 (schemas aislados del dominio) ·
BC-34 (neutralidad) · BC-35 (sin duplicación de wire) · BC-45 (types/contracts no importan
kafka) · BC-46 (`enums` stdlib-only) · BC-47 (`kafka` no importa dominio) · BC-48 (`utils` genérico).

### SafeOps

- `pip-audit --requirement pyproject.toml` en CI (vulnerabilidades conocidas).
- Bandit `-ll` en CI (job `security`, umbral BLOCKER) + pre-commit.
- Gitleaks en CI (push/PR a main) + pre-commit.
- CodeQL en CI (push/PR + schedule weekly, Python, análisis de dataflow).
- Trivy filesystem scan en CI (push/PR + schedule weekly, CRITICAL/HIGH).
- Semgrep en CI (reglas de arquitectura, non-blocking).
- Dependabot semanal (ecosistema `pip` + `github-actions`).
- Pre-commit: ruff, import-linter, mypy shared/, SSOT — detección local antes del commit.

### SafeOps — LOCAL BYPASS ≠ REPOSITORY BYPASS (M22-B)

- `pre-commit` (`ruff, import-linter:51, mypy shared/, SSOT`) es **control local / feedback temprano** — puede saltarse con `git commit --no-verify` (`-n`) por diseño, no es fuente de autoridad.
- `CI` `OrangeCashMachine CI` (`ocm-ci.yml` 13 jobs: `architecture`, `engineering-health`, `app-guard`, `domain-guard`, `trading-guards`, `unit-tests`, `integration-tests`, `config-validation`, `quality`, `semgrep` non-blocking, `policy-gate`, `security`, `Analyze`, `Scan`) es **validación autoritativa y reproducible** — no saltable vía `--no-verify`.
- `Required Status Checks` (`Branch Protection` `main` `strict: true`, 13→14 contexts incluyendo `Policy gate (evidence hash)` tras M22-B) es **condición técnica de integración** — `PR` solo mergeable si `CI PASS`.
- `Branch Protection` / `Rulesets` (`enforce_admins: true`, `allow_force_pushes: false`, `allow_deletions: false`) es **enforcement del repositorio** — impide `push directo a main` y `admin bypass`.

**Principio:** `git commit --no-verify` puede omitir hooks locales, pero **no proporciona vía para saltar** `CI` → `Required Status Checks` → `Branch Protection` → `main`. **Git no registra de forma fiable `used_no_verify=true` en el commit** (no hay atributo `commit --no-verify` en `git log --format=fuller`), por lo que M22-B es `enforcement server-side`, no `forensics` histórica (`m22_no_verify_in_history` descartado).

## 9. Series de ADR — serie canónica y serie heredada

La serie canónica vive en `docs/architecture/decisions/ADR-NNNN-*.md`
(§3). La serie raíz `docs/architecture/0000-0005*.md` quedó **deprecada
2026-08-03** (auditoría de composition roots, hallazgo H5 — colisión de
numeración). Se conserva como registro histórico con banner de deprecación
en cada archivo; **no usar su numeración para referencias nuevas**.

### Mapa serie heredada → serie canónica

| Serie heredada (`docs/architecture/`) | Serie canónica (`docs/architecture/decisions/`) |
|---|---|
| `0000-principios-arquitectonicos` | — (sin equivalente; principios base) |
| `0001-bounded-contexts-composition-root` | — (sin equivalente directo; lectura histórica) |
| `0002-event-driven-kappa-architecture` | — (sin equivalente; supersedida en notas) |
| `0003-composition-root-jerarquico` | `ADR-0003-trading-composition-root-narrow-constructor` (tema distinto) |
| `0004-rebalance-service-capacidad-adelantada` | `ADR-0004-bc47-market-data-import-boundary` (tema distinto) |
| `0005-hydra-reemplaza-cli-legado` | `ADR-0005-trading-engine-internal-external-split` (tema distinto) |

Nota: el log de verificación `0006-verificacion-adrs-vs-codigo` se reubicó
en `docs/architecture/logs/verificacion-adrs-vs-codigo-2026-08-02.md`
(no es un ADR y colisionaba con `decisions/ADR-0006`).

Regla: referencias nuevas a decisiones de arquitectura apuntan a
`decisions/ADR-NNNN-*`. La serie heredada solo se cita como contexto
histórico y nunca por su número de forma ambigua.

## 10. Staged Ports Gobernados (ADR-0044)

Política adoptada por decisión humana 2026-09-24 (modelo híbrido). Implementación
técnica del enforcement: **ARCH-006 consumo de registro + golden + tests IMPLEMENTADOS**
(2026-11-24); **M26** (validación staged ports en `audit_validator`) sigue pendiente
como trabajo futuro; CI policy gate bloqueante vigente.

Aplica a **todo Staged Port de OCM, presente o futuro**; MarketDataViewPort es el
primer caso motivador, no el único.

### Cuándo se permite

Un Port sin consumidor solo puede existir como **Staged Port** con decisión
arquitectónica explícita (ADR) y registro declarativo completo en
`policies/registry.yaml` (sección `staged_ports`): ADR + fase + consumidor futuro +
tracking + owner + expiry.

### Qué necesita

- ADR que lo justifique (con sección).
- Fase actual y fase objetivo (con consumidor previsto).
- `tracking_item` real en `docs/plans/tracking.yaml`.
- Owner (categoría existente del registry).
- `expires` ISO-8601 (`YYYY-MM-DD`), obligatorio, futura en el momento de la
  autorización/registro y no indefinida. No se aceptan `indefinite`/`never`/`null`/
  `TBD`/`open-ended` como sustitutos. Su **ausencia invalida el registro** como Staged
  Port. La fecha concreta de cada caso la fija una decisión humana (caso por caso; un
  ejemplo aislado no es una convención normativa); la renovación exige reautorización
  explícita con nueva fecha.

### Qué NO es

No es una excepción libre ni un permiso indefinido. Un Port sin consumidor y sin
registro staged válido es un **huérfano** y debe fallar (ARCH-006).

### Qué ocurre al expirar

`expires` es obligatorio. Sin `expires` válido o vencido, el staged deja de ser
válido y los gates bloquean hasta nueva autorización o cierre del caso
(reautorización con nueva justificación, o retirada del port). La expiración no se
extiende automáticamente: antes de vencer se revisa el caso — cerrar/eliminar el
Staged Port si el trabajo dejó de ser válido, o nueva autorización con nueva fecha y
trazabilidad de `adr`/`justification`/`tracking`/`owner`/`target_phase`/`expires`.

### Qué ocurre al completarse

Cuando el consumidor real existe, el Port deja de ser staged, se elimina su entrada
del registro y ARCH-006 lo trata como Port normal con consumidor.

### Quién controla

- **ARCH-006** — guard contra Ports huérfanos; **consume el estado staged válido**
  (`architecture_linter/staged_ports.py` + `rules/arch_006.py`; golden y tests staged PASS).
- **Policy validation** — `audit_validator` audita el registro (**M26** para staged
  ports: pendiente); CI policy gate sigue bloqueante. Nota: `policies/evidence.json`
  atesta `staged_ports.py`/`arch_006.py` pero `policy-gate-evidence` aún no verifica
  esos 2 hashes (F-OCM-24).

### Relación con CI

Gates permanecen bloqueantes: `orphan → FAIL`, `staged inválido → FAIL`,
`staged expirado → FAIL`, `staged legítimo → PASS`. No se degrada ningún gate.

## Addendum 2026-08-09 — convencion de campos estructurados en tracking.yaml

**Contexto:** `engineering_health_check.py` (no listado antes en la seccion
"Scripts de gobernanza" — se suma aqui) valida que toda entrada `estado: HECHO`
tenga `fecha_cierre` y `cadena.cierre.evidencia` (o `cadena.cierre.referencia`)
no vacios. No valida el contenido de los demas eslabones individualmente.

**Convencion adoptada** (aditiva, opcional, sin retrofit de entradas
existentes, sin cambio al validador):

- `referencia:` se mantiene siempre como contexto humano/documental en todos
  los eslabones de `cadena`.
- `implementacion.estado: HECHO` → sumar `commit: "<hash>"` cuando exista un
  commit real asociado.
- `ci.estado: HECHO` → sumar `workflow: "<nombre>"` cuando corresponda a un
  workflow de CI identificable.
- `tests`, `evidencia`, `cierre` y el resto de eslabones siguen usando solo
  `referencia:` salvo que en el futuro surja un identificador estructurado
  util para alguno.
- Aplica unicamente a entradas `B-XX` nuevas desde esta fecha en adelante —
  las ~45 entradas existentes no se retrofitean.

**Ejemplo:**
```yaml
cadena:
  implementacion: {estado: HECHO, commit: "0f3c2fd", referencia: "descripcion"}
  ci: {estado: HECHO, workflow: "ocm-ci.yml", referencia: "suite completa"}

```

**No aplica todavia:** exigir estos campos en `engineering_health_check.py`
(harian falta como requeridos solo si se decide formalizar mas adelante) ni
adopcion de OSCAL como formato de trabajo -- esta convencion es un paso
intermedio compatible que deja la puerta abierta a exportar OSCAL como
artefacto derivado en el futuro, sin migrar el flujo diario.

## Autoridad decisoria

La autoridad para resolver contradicciones normativas, aprobar cambios
en documentos de gobernanza, levantar GATE C, autorizar IMPLEMENTATION
y decidir Q2 recae en el titular de la cuenta `OrangeCashDigital`
(propietaria del repositorio), según ADR-0058.

Cada competencia se ejerce por separado. Aprobar una no implica
aprobar las demás.
