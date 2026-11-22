# Política de Archivado de Auditorías (`docs/audits/README.md`)

## 1. Objetivo
Preservar la historia de auditorías de OCM sin saturar el espacio de trabajo activo.

## 2. Política de Archivado
- **Archivar:** Auditorías anteriores a 2026-10-01 o no referenciadas desde documentos operativos (README, PLAN-Maestro-Ingenieria, docs/incidents).
- **Vigentes:** Auditorías post 2026-10-01 o con referencia explícita de vigencia.

## 3. Estructura
- `docs/audits/`: Auditorías actuales.
- `docs/audits/archive/`: Auditorías históricas (solo lectura).

## 4. Naming
- `AUDIT_OCM_<nombre-slug>_<YYYY-MM-DD>.md`

## 5. Decisiones
Todo movimiento debe ser validado contra `docs/PLAN-Maestro-Ingenieria.md`. Si una auditoría antigua es necesaria, se recupera del archivo mediante `git mv`.
