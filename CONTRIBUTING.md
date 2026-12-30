# Contribuir a OrangeCashMachine

## Principio de seguridad y gobernanza

Los agentes de IA (OpenCode, Claude, etc.) tienen permisos de **solo
lectura** sobre git y GitHub en este repositorio. Toda mutación —
`git add`, `git commit`, `git push`, `gh pr create`, `gh pr merge` —
la ejecuta exclusivamente el humano.

Esto no es una limitación técnica: es una decisión de gobernanza. El
humano es el único autorizado a modificar el remoto.

### Cómo está implementado

1. **`opencode.json`**: permisos del agente. `git add/commit/push`,
   la red y la edición de archivos de gobernanza están en `deny`.
2. **`pre-commit`**: lint, secretos, arquitectura y tests locales.
3. **`AGENTS.md`**: reglas que el agente lee al arrancar.
4. **Protección de `main`**: checks obligatorios, historia lineal,
   sin force push ni borrado. Es el control que no se puede saltar.

### Setup tras clonar

~~~bash
uv sync --group dev
uv run pre-commit install --hook-type pre-commit --hook-type pre-push
~~~

Ver `docs/agents/opencode-omo-setup.md` para la configuración completa.

### Flujo de contribución

1. Rama desde `main`: `git switch -c feat/mi-cambio`
2. Cambios + tests
3. Commit siguiendo conventional commits (`feat:`, `fix:`, `docs:`, `chore:`)
4. `git push -u origin feat/mi-cambio`
5. PR con `gh pr create`
6. Esperar los checks obligatorios en verde
7. Merge **solo humano** (el agente tiene `gh pr merge` en `deny`)

Los cambios de gobernanza siguen el mismo flujo; los hace un humano.
