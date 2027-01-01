# OCM Clean Code Standard

## 1. Funciones y Métodos
- CC-01: Responsabilidad Única. Cada función debe tener un propósito claro y documentado.
- CC-02: Complejidad. Máximo 20 líneas por función. Evitar anidamiento > 3.

## 2. Clases y Módulos
- CC-03: Cohesión. Clases con una sola razón para cambiar (SRP).
- CC-04: Dependencias. Inyectar siempre mediante puertos (DIP).

## 3. Tipado y Contratos
- CC-05: Tipos explícitos. Prohibido `Any`. Prohibido `# type: ignore`.
- CC-06: Fail-Closed. Los estados desconocidos deben levantar excepción o invalidar la operación.

## 4. Manejo de Errores
- CC-07: Excepciones. Diferenciar errores recuperables de fallos fatales. No silenciar excepciones.

## 5. Observabilidad
- CC-08: Log estructurado. Incluir contexto (symbol, exchange, event_id) siempre.

## 6. Validación de Reglas
- Automatizable mediante: Ruff, Mypy, architecture_linter.
EOF
filePath: