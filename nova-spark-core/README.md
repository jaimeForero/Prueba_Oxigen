# nova-spark-core

Core ingestion and schema utilities for the NovaRetail Data Platform (PySpark / Databricks).

## Uso

```python
from nova_spark_core import IngestionEnricher, RowHashRule, SourceAuditRule

enricher = IngestionEnricher(
    rules=[
        SourceAuditRule(source_system="sales_stream"),          # _ingested_at, _source_system
        RowHashRule(columns=["sale_id", "amount", "channel"]),  # _row_hash (SHA-256)
    ]
)
bronze_df = enricher.enrich(raw_df)
```

`RowHashRule(columns, output_column="_row_hash")`

- Hash SHA-256 determinista (hex, 64 caracteres) de las columnas indicadas, **en ese orden**.
- Los valores se serializan como array JSON antes del hash: `NULL`, `""` y `"null"` dan hashes distintos y
  los separadores dentro de los datos no producen colisiones (a diferencia de `concat_ws`).
- Solo depende de los valores (no de nombres ni tipos de columna). Los timestamps se formatean con la zona
  horaria de la sesión: mantén `spark.sql.session.timeZone` fijo (UTC) si comparas hashes entre jobs.
- Falla con `ValueError` si falta alguna columna o la lista está vacía.
- `output_column` permite, por ejemplo, un `_pk_hash` de claves y un `_row_hash` de contenido para CDC.

## Desarrollo local

Requisitos: Python 3.10 (igual que Databricks Runtime 14.3 LTS), Java 17 para Spark local y Poetry 2.x.

```bash
make install          # poetry install
make lint             # poetry check --lock + ruff check + ruff format --check
make test             # pytest con cobertura (umbral 90 %)
make build            # poetry build -> dist/*.whl
make publish-dry-run  # simula la publicación en el registro privado
make simulate-release  # job de release completo en un clon temporal (sin push, publish en dry-run)
```

## Versionado (SemVer automático)

La versión **no se edita a mano**: la calcula `python-semantic-release` a partir de los commits
([Conventional Commits](https://www.conventionalcommits.org/)) desde el último tag `nova-spark-core-vX.Y.Z`.
Como el repositorio contiene también la ETL, solo cuentan los commits que tocan esta carpeta (parser
`conventional-monorepo`): un `feat:` de la ETL no sube la versión de la librería.
Los PR se integran con *squash merge*, así que el título del PR es el commit que cuenta (CI lo valida).

| Commit / título de PR                          | Efecto  | Ejemplo        |
|------------------------------------------------|---------|----------------|
| `fix: ...`, `perf: ...`                        | PATCH   | 1.3.0 → 1.3.1  |
| `feat: ...`                                    | MINOR   | 1.3.0 → 1.4.0  |
| `feat!: ...` o pie `BREAKING CHANGE: ...`      | MAJOR   | 1.3.0 → 2.0.0  |
| `docs:`, `ci:`, `test:`, `chore:`, `refactor:` | ninguno | —              |

## CI/CD (GitHub Actions)

Los workflows están en la raíz del repositorio y solo se activan con cambios en `nova-spark-core/`.

- **`.github/workflows/nova-spark-core-ci.yml`** (cada PR a `main`): título de PR convencional,
  `poetry check --lock`, ruff (lint + formato), tests unitarios con cobertura en Python 3.10 y 3.11 (runtimes LTS de Databricks)
  y `poetry build`. Se reutiliza como puerta de calidad en la release.
- **`.github/workflows/nova-spark-core-release.yml`** (cada push a `main`, o a mano desde la pestaña
  Actions): repite el CI → calcula la versión, actualiza `pyproject.toml` y `CHANGELOG.md`, hace commit y tag en local → `poetry build` → publica en el registro
  privado (`scripts/publish.sh`) → solo entonces hace push atómico de commit + tag y crea la GitHub Release
  con el wheel adjunto. Si falla la publicación no queda ningún tag huérfano y basta con relanzar el job.

### Configuración necesaria en GitHub

| Dónde                             | Nombre                      | Valor                                                       |
|-----------------------------------|-----------------------------|-------------------------------------------------------------|
| Environment `release` → variable  | `PRIVATE_REGISTRY_URL`      | URL de subida (Azure Artifacts, JFrog, CodeArtifact…)       |
| Environment `release` → secret    | `PRIVATE_REGISTRY_USERNAME` | usuario o cuenta de servicio                                |
| Environment `release` → secret    | `PRIVATE_REGISTRY_TOKEN`    | PAT / API key                                               |
| Branch protection de `main`       | —                           | PR obligatorio + checks de `CI` en verde                    |

Sin `PRIVATE_REGISTRY_URL`/`TOKEN` la publicación se ejecuta en modo `--dry-run` (simulación). Si `main` está
protegida frente a pushes directos, el job de release debe usar un token de GitHub App con permiso de bypass
en lugar del `GITHUB_TOKEN`.
