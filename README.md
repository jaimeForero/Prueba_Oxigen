# NovaRetail · DataOps Software Engineer — Technical Challenge

```
.
├── .github/workflows/      # CI/CD de la librería (solo se activa con cambios en nova-spark-core/)
│   ├── nova-spark-core-ci.yml        # en cada PR
│   └── nova-spark-core-release.yml   # en cada merge a main
├── nova-spark-core/        # librería compartida: Parte 1 + Parte 2
│   ├── nova_spark_core/    #   RowHashRule en ingestion.py
│   ├── tests/              #   tests originales + test_row_hash.py
│   ├── scripts/            #   publish.sh, simulate-release.sh
│   └── Makefile
└── etl-sales-pipeline/     # ETL que consume la librería: Parte 3
    └── docs/parte-3-propagacion-y-despliegue.md
```

La prueba trabaja con **dos proyectos**: la librería `nova-spark-core` y la ETL `etl-sales-pipeline`, que la usa
como dependencia. En NovaRetail vivirían en repositorios separados; aquí van juntos en un único repositorio por
comodidad de entrega. Por eso los workflows solo miran la carpeta de la librería y su versión se calcula solo con los
commits que la tocan. El historial sigue Conventional Commits, y el tag `nova-spark-core-v1.2.0` es el punto de
partida de la automatización.

## Decisiones

### Parte 1 — `RowHashRule` → `nova-spark-core` 1.3.0

- Clase nueva `RowHashRule(EnrichmentRule)` exportada en el paquete. **No se modifica ninguna clase ni firma
  existente**, así que es una MINOR: **1.2.0 → 1.3.0**.
- `_row_hash` = SHA-256 de los valores de las columnas configuradas, en su orden. Antes del hash los valores se
  serializan como **array JSON** en lugar del habitual `concat_ws('||', ...)`: comprobé que `concat_ws` colisiona
  (`("a", NULL)` y `(NULL, "a")` dan el mismo hash, igual que `("a||","b")` y `("a","||b")`), lo que en
  deduplicación o CDC significa perder o confundir registros. Con JSON, `NULL`, `""` y `"null"` son distintos.
- Falla pronto (`ValueError`) si falta una columna o la lista está vacía: un hash calculado sobre menos columnas de
  las previstas sería un error silencioso. `output_column` es opcional (p. ej. `_pk_hash` frente a `_row_hash` en CDC).
- 13 tests nuevos, entre ellos uno que compara contra una implementación de referencia con `hashlib`, los casos de
  colisión y la composición con `SourceAuditRule` en `IngestionEnricher`. Cobertura del 100 %.
- **Retrocompatibilidad demostrada:** los tests unitarios y E2E de `etl-sales-pipeline` pasan igual contra el wheel
  1.2.0 y contra el 1.3.0.

### Parte 2 — CI/CD (GitHub Actions)

- **CI en cada PR:** título de PR en Conventional Commits (con *squash merge* es el commit que decide la versión),
  `poetry check --lock`, ruff (lint + formato), tests con umbral de cobertura en **Python 3.10 y 3.11**, que son los
  de los runtimes LTS de Databricks 14.3 y 15.4, y `poetry build`.
- **Release en `main`:** reutiliza el CI como puerta y usa **python-semantic-release** para calcular la versión desde
  los commits (`fix`→PATCH, `feat`→MINOR, `!`/`BREAKING CHANGE`→MAJOR) y actualizar `pyproject.toml` y
  `CHANGELOG.md`. Después hace `poetry build` y publica en el registro privado.
- **Un repo con dos proyectos:** los workflows tienen filtro de rutas (`nova-spark-core/**`) y semantic-release usa
  el parser `conventional-monorepo`, que solo cuenta los commits que tocan la carpeta de la librería. Comprobado: un
  `feat` (incluso un breaking change) de la ETL no genera versión nueva de la librería. Los tags llevan prefijo
  (`nova-spark-core-v1.3.0`) para que no se confundan con futuras versiones de la ETL.
- **Orden de la release:** el commit y el tag se crean en local y solo se publican (push atómico + GitHub Release)
  **después** de subir el wheel al registro. Si la publicación falla no queda un tag huérfano y basta con relanzar.
  Si `main` avanzó mientras tanto, esa ejecución se salta y la siguiente publica todo.
- **Registro privado simulado:** `scripts/publish.sh` usa `poetry publish` con credenciales por variables de
  entorno (nunca en disco ni en la línea de comandos) y sirve para Azure Artifacts, JFrog o CodeArtifact. Sin
  credenciales hace `--dry-run`. Descarté GitHub Packages porque **no tiene registro de Python**.
- Versiones fijadas (Poetry 2.4.3, python-semantic-release 10.7.0, acciones `@v6`/`@v5` con Node 24) y
  permisos mínimos por job.

### Parte 3 — Propagación y despliegue en Databricks

En [`etl-sales-pipeline/docs/parte-3-propagacion-y-despliegue.md`](etl-sales-pipeline/docs/parte-3-propagacion-y-despliegue.md).
En resumen: `repository_dispatch` + cron → PR automático que actualiza `poetry.lock`; tests de contrato de los
consumidores *antes* de publicar la librería; auto-merge para PATCH/MINOR y revisión manual para MAJOR (que nunca
entra sola gracias a `^1.x`); despliegue con Asset Bundles autenticado por OIDC, con ejecución de humo en staging y
aprobación en prod. El documento empieza con **problemas reales del repo actual** que romperían cualquier
automatización: el wheel de la ETL depende de una ruta `file:///` local, `job_clusters` está a nivel de tarea,
`workspace.host` no admite variables y el DBR 14.3 llega a fin de soporte en febrero de 2027.

## Entorno de desarrollo

Cómo lo he montado (Linux; en macOS/Windows es equivalente):

| Herramienta | Versión          | Notas                                                                    |
|-------------|------------------|--------------------------------------------------------------------------|
| Python      | 3.10 (y 3.11)    | instalado con `uv python install 3.10`, igual que DBR 14.3 LTS           |
| Java        | 17 en CI         | necesario para Spark local (en local también funcionó con 21)            |
| Poetry      | 2.4.3            | `poetry config virtualenvs.in-project true`                              |
| PySpark     | 3.5.x            | resuelto por `poetry.lock`                                               |

Si los workers de Spark arrancan con otro Python del sistema fallan con `PYTHON_VERSION_MISMATCH`. Por eso
`tests/conftest.py` fija `PYSPARK_PYTHON` al intérprete del venv (en la ETL se exporta a mano, ver su README).

## Cómo probar los flujos

**Librería** (`cd nova-spark-core`):

```bash
poetry env use python3.10
make install           # dependencias
make lint              # poetry check --lock + ruff check + ruff format --check
make test              # 16 tests, cobertura 100 % (umbral 90 %)
make build             # dist/nova_spark_core-1.3.0-py3-none-any.whl
make publish-dry-run   # publicación simulada en el registro privado
make simulate-release  # el job de release completo en un clon temporal: 1.2.0 -> 1.3.0,
                       # CHANGELOG, tag, build y publish (sin push)
```

**Retrocompatibilidad con la ETL** (desde la raíz):

```bash
cd nova-spark-core
git worktree add /tmp/v120 nova-spark-core-v1.2.0
(cd /tmp/v120/nova-spark-core && poetry build -o /tmp/wheels) && git worktree remove /tmp/v120
poetry build -o /tmp/wheels
cd ../etl-sales-pipeline && poetry env use python3.10 && poetry install
export PYSPARK_PYTHON="$(poetry env info -p)/bin/python"
for v in 1.2.0 1.3.0; do
  poetry run pip install -q --no-deps --force-reinstall "/tmp/wheels/nova_spark_core-$v-py3-none-any.whl"
  poetry run pytest -q tests/unit tests/e2e
done
```

**En GitHub:** el primer `git push -u origin main --follow-tags` lanza el workflow *nova-spark-core Release*: pasa
el CI, calcula 1.3.0, simula la publicación y crea el tag `nova-spark-core-v1.3.0` con su GitHub Release. Si no se
lanzara solo, se ejecuta a mano desde la pestaña **Actions** (*Run workflow*). Para publicar de verdad, crea el
environment `release` con la variable `PRIVATE_REGISTRY_URL` y los secretos
`PRIVATE_REGISTRY_USERNAME`/`PRIVATE_REGISTRY_TOKEN`. A partir de ahí, un PR titulado `fix: ...` que toque la
librería publica 1.3.1 y uno `feat!: ...` publica 2.0.0.

## Verificación realizada

| Comprobación                                                   | Resultado                                     |
|----------------------------------------------------------------|-----------------------------------------------|
| Tests de la librería (Python 3.10 y 3.11)                      | 16/16, cobertura 100 %                        |
| ruff lint + format, `poetry check --lock`                      | sin errores                                   |
| Tests de la ETL contra 1.2.0 y 1.3.0                           | 2/2 en ambos                                  |
| Cálculo de versión de semantic-release                         | 1.3.0 desde 1.2.0; `fix`→1.3.1; `feat!` y `BREAKING CHANGE`→2.0.0; solo `ci`/`docs`→sin release |
| Commits que solo tocan la ETL                                  | no generan versión de la librería             |
| `make simulate-release`                                        | versión, CHANGELOG, tag, build y publish dry-run OK |
| actionlint + shellcheck sobre los workflows y los scripts      | sin avisos                                    |
| `griffe check` (detección de breaking changes, propuesto en la Parte 3) | sin cambios 1.2.0→1.3.0; detecta un parámetro renombrado |

## Supuestos y límites

- Los dos proyectos se han reconstruido a partir de los ficheros del enunciado. En la ETL he asumido `tests/unit` y
  `tests/e2e`, y en la librería he creado el `README.md` que su `pyproject.toml` exige para `poetry build`.
- Los workflows están validados estáticamente (actionlint) y su lógica de release se ha ejecutado en local, pero no
  en runners de GitHub: la primera ejecución real será al hacer push. Lo relativo a Databricks (Parte 3) es diseño: no se ha
  desplegado en ningún workspace ni se ha validado el bundle con el CLI.
- El autor de los commits es un placeholder (`DataOps Candidate`). Para poner el tuyo, tras configurar
  `user.name`/`user.email`:

  ```bash
  git rebase -r --root --exec 'git commit --amend --no-edit --reset-author'
  # el rebase deja el tag en el commit antiguo y semantic-release lo perdería: se vuelve a colocar
  git tag -fa nova-spark-core-v1.2.0 -m "nova-spark-core 1.2.0" "$(git rev-list --max-parents=0 HEAD)"
  ```
