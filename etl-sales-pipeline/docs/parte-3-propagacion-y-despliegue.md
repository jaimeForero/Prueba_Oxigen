# Parte 3 — Propagación de dependencias y despliegue en Databricks

Diseño de los workflows y scripts para que una nueva versión de `nova-spark-core` llegue a
`etl-sales-pipeline` (y al resto de ETLs consumidoras) y a Databricks sin pasos manuales, sin bloquear el día a día
y sin poner en riesgo producción. Según el enunciado, aquí no se implementa: se describe el enfoque, con
fragmentos cortos donde aclaran.

> En NovaRetail la librería y cada ETL viven en **repositorios separados**, y el diseño lo asume (por ejemplo, el
> aviso entre repos con `repository_dispatch`). En esta entrega van juntos en un único repositorio solo por comodidad.

```mermaid
flowchart LR
    A[PR en nova-spark-core] -->|CI: lint + tests + tests de contrato de consumidores| B[merge a main]
    B --> C[release.yml: SemVer, poetry build, publish]
    C -->|repository_dispatch con versión y tipo de bump| D[ETL: dependency-update.yml]
    D --> E[PR fix-deps con poetry.lock actualizado]
    E -->|CI de la ETL: unit + E2E| F{PATCH / MINOR / MAJOR}
    F -->|PATCH o MINOR en verde| G[auto-merge]
    F -->|MAJOR| H[revisión manual + migración]
    G --> I[deploy staging + ejecución de humo]
    H --> I
    I -->|gate del environment prod| J[deploy prod]
```

---

## 0. Lo que hay que corregir antes de automatizar

Revisando el repo he encontrado cosas que romperían el flujo, sea cual sea la automatización encima:

1. **Dependencia por `path`.** `nova-spark-core = {path = "../nova-spark-core"}` hace que `poetry build` genere un
   wheel con `Requires-Dist: nova-spark-core @ file:///home/.../nova-spark-core` (comprobado al construirlo). Ese
   wheel no es instalable en un cluster. Hay que consumir la librería desde el registro privado, con fuente
   explícita para evitar *dependency confusion* (que `pip` acabe bajando un `nova-spark-core` homónimo de PyPI):

   ```toml
   [[tool.poetry.source]]
   name = "nova-private"
   url = "https://<registro>/simple/"
   priority = "explicit"          # solo se usa para los paquetes que lo piden

   [tool.poetry.dependencies]
   nova-spark-core = { version = "^1.3.0", source = "nova-private" }
   ```

   La restricción `^1.3.0` (>=1.3.0, <2.0.0) admite PATCH y MINOR pero nunca cruza a una MAJOR, y `poetry.lock`
   (versionado en Git) fija la versión exacta probada.

2. **`databricks.yml`:**
   - `job_clusters` está declarado *dentro* de la tarea. En la Jobs API va al nivel del job y la tarea lo referencia
     con `job_cluster_key`; tal cual, la tarea se queda sin cómputo.
   - `host: ${DATABRICKS_STAGING_HOST}` no es sintaxis de bundles, y además `workspace.host` no admite interpolación
     de variables. El host (que no es secreto) se escribe literal por target, o se omite y el CI lo pasa en
     `DATABRICKS_HOST`.
   - `staging` usa `mode: development`, que prefija los recursos con el usuario y pausa los schedules. Sirve para un
     target `dev` personal, pero no para un staging compartido que despliega el CI: staging debe parecerse a prod
     (sin `mode: development`, con `run_as` de un service principal).
   - Solo se adjunta el wheel de la ETL: el cluster tiene que resolver `nova-spark-core` por su cuenta (ver §1.3).
   - `14.3.x` (Spark 3.5.0, Python 3.10) llega a fin de soporte el 1 de febrero de 2027. Conviene planificar ya la
     migración a un LTS más reciente (15.4 LTS tiene soporte hasta agosto de 2027) y que la matriz de CI siga al
     runtime objetivo.
   - El wheel no declara entry points. `entry_point: run_pipeline` funciona solo porque Databricks recurre a llamar
     a `etl_sales.run_pipeline()`. Es más explícito declararlo en `[tool.poetry.scripts]`.

3. **`pyspark` como dependencia de runtime** (en la librería y en la ETL). En Databricks lo aporta el runtime, e
   instalar `pyspark` desde PyPI encima puede romper el entorno (en serverless Databricks lo prohíbe
   expresamente). Debería ir en el grupo `dev` (para tests locales) y no en las dependencias del wheel. En
   `nova-spark-core` lo haría en una release propia con nota en el CHANGELOG. `etl-sales-pipeline` ya declara
   `pyspark` por su cuenta, así que no le afecta.

---

## 1. Detección y actualización de dependencias

### 1.1 Disparo (push + red de seguridad)

- **Evento:** al final de `release.yml` de `nova-spark-core`, un paso envía un `repository_dispatch`
  (`event_type: nova-spark-core-released`) a cada repo consumidor, con
  `{version, previous_version, bump: patch|minor|major}`. La lista de consumidores vive en un `consumers.yml` del
  repo de la librería, y el token es de una GitHub App con acceso solo a esos repos.
- **Red de seguridad:** el mismo workflow del consumidor tiene también `schedule` (diario) y `workflow_dispatch`, por
  si se pierde un evento o se añade un consumidor nuevo.

### 1.2 Workflow `dependency-update.yml` en cada ETL

1. Checkout y Poetry con las credenciales del registro por variables de entorno
   (`POETRY_HTTP_BASIC_NOVA_PRIVATE_USERNAME/PASSWORD`, igual que `scripts/publish.sh` de la librería).
2. Script `scripts/update_nova_spark_core.py` (pocas decenas de líneas):
   - lee la versión bloqueada actual (`poetry show nova-spark-core`) y la última del registro;
   - calcula el tipo de salto comparando las versiones (no se fía solo del payload, así sirve también en el cron);
   - mismo MAJOR → `poetry update nova-spark-core` (solo cambia `poetry.lock`);
   - nueva MAJOR → `poetry add "nova-spark-core@^X.0.0" --source nova-private` (cambia restricción + lock);
   - escribe `bump`, `from` y `to` en `GITHUB_OUTPUT`.
3. Abre o actualiza un PR (`peter-evans/create-pull-request`) en la rama `deps/nova-spark-core`:
   - título convencional `fix(deps): bump nova-spark-core 1.3.0 -> 1.3.1` (`feat(deps)!:` para MAJOR), de forma que
     la propia ETL saque su versión con el cambio y quede trazable;
   - etiquetas `dependencies` y `semver:patch|minor|major`, y en el cuerpo las release notes de la GitHub Release;
   - una sola rama, así que si llega 1.3.2 antes de mergear 1.3.1, el PR se actualiza en vez de acumularse.

Alternativa sin código propio: **Renovate** (soporta Poetry, registros privados y reglas de auto-merge por tipo de
actualización). Si la organización ya lo usa, lo prefiero al script. El resto del diseño no cambia.

### 1.3 Cómo llega la librería al cluster (ecosistema Databricks)

El cluster **no lee `poetry.lock`**: si solo se instala el wheel de la ETL, el cluster resolverá
`nova-spark-core>=1.3,<2` en el arranque y podría coger una 1.4.0 que no se ha probado con esta ETL. Por eso:

- **Índice privado a nivel de workspace.** Los admins configuran los *default Python package repositories* del
  workspace (scope de secretos `databricks-package-management`) apuntando `pip-index-url` a un repositorio virtual
  del registro privado que también hace de proxy de PyPI. Las credenciales quedan centralizadas, ningún job las ve y
  no hay *dependency confusion* porque el único índice es el privado. Según la nube y el tipo de cómputo esta
  función puede estar aún en preview. Si no está disponible, la alternativa es un init script que escribe
  `pip.conf` leyendo un secreto.
- **Versión exacta en el job.** El CI extrae la versión bloqueada (`poetry show nova-spark-core`) y la pasa al
  bundle (`--var nova_spark_core_version=1.3.1`). El job la instala explícitamente con `pypi: nova-spark-core==X.Y.Z`
  además del wheel de la ETL. Así se ejecuta exactamente la versión que pasó los tests.
- **Runtime y Python alineados.** El CI de la ETL usa la misma versión de Python que el `spark_version` del job
  (3.10 para 14.3 LTS, 3.11 para 15.4 LTS) y `pyspark` 3.5.x, como ya hace la matriz de `nova-spark-core`.

---

## 2. Control de backwards compatibility

### 2.1 Dos barreras

**Antes de publicar la librería (shift-left)**, en el CI de `nova-spark-core`:

- *Tests de contrato de consumidores:* un job con matriz sobre `consumers.yml` hace checkout de cada ETL, instala sus
  dependencias desde su lock, sobrescribe la librería con el wheel construido en el PR (`pip install --no-deps
  dist/*.whl`) y ejecuta sus tests unitarios y E2E. Si un PR que **no** está marcado como breaking (`!`) rompe a un
  consumidor, el CI se pone en rojo: o se arregla, o se declara MAJOR. Así se pillan las violaciones de SemVer
  antes de que lleguen al registro. Es exactamente lo que hice a mano para la Parte 1 (tests de la ETL contra 1.2.0
  y 1.3.0).
- *Diff de API pública:* `griffe check nova_spark_core --against <último tag>` detecta símbolos eliminados o
  firmas cambiadas y exige `!` en el título del PR si los hay. Comprobado sobre este repo: entre `v1.2.0` y 1.3.0
  no detecta nada, y renombrar un parámetro de `SourceAuditRule` hace que falle.

**Después de publicar**, en el PR de actualización de cada ETL: su CI (ruff + tests unitarios + E2E con Spark local)
se ejecuta contra el `poetry.lock` actualizado. Como etapa opcional, despliegue en staging y ejecución de humo
(§3).

### 2.2 Política PATCH / MINOR frente a MAJOR

|                        | PATCH / MINOR                                           | MAJOR (breaking change)                                       |
|------------------------|---------------------------------------------------------|---------------------------------------------------------------|
| Restricción            | no cambia (`^1.x`), solo el lock                        | cambio explícito a `^2.0.0`                                   |
| PR                     | automático, `semver:patch/minor`                        | automático pero en borrador, `semver:major`, asignado vía CODEOWNERS |
| Merge                  | **auto-merge** si el CI está en verde                   | **manual**, con review y guía de migración enlazada          |
| Staging                | despliegue automático + ejecución de humo               | igual, tras el merge                                          |
| Producción             | automático si staging pasa                              | aprobación manual (environment `prod` con *required reviewers*) |
| Si fallan los tests    | el PR queda abierto, se abre un issue `semver-violation` en la librería y prod sigue con la versión anterior | el equipo de la ETL migra a su ritmo; mientras tanto sigue en 1.x |

Para no bloquear el día a día:

- `^1.x` garantiza que una MAJOR nunca entra sola; un PR de dependencias fallido no bloquea el resto de PRs,
  porque `main` sigue con el lock anterior.
- **Deprecación antes de eliminar:** lo que se va a quitar en la MAJOR se marca antes con `DeprecationWarning` en una
  MINOR. Los consumidores ejecutan un job no bloqueante con `-W error::DeprecationWarning` para enterarse con
  antelación.
- **Rama de mantenimiento `release/1.x`** en la librería durante una ventana pactada (p. ej. 3 meses tras la 2.0.0)
  para correcciones críticas, de modo que quien aún no ha migrado sigue recibiendo PATCH.

---

## 3. Despliegue en Databricks

Con **Databricks Asset Bundles** (el `databricks.yml` existente; en la documentación más reciente aparecen como
*Declarative Automation Bundles*) y el CLI instalado con `databricks/setup-cli`.

**Autenticación:** un service principal por entorno, con *workload identity federation* de GitHub Actions
(`DATABRICKS_AUTH_TYPE=github-oidc`, `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, permiso `id-token: write`). No hay
secretos que rotar, y la política de federación se ata al environment (`repo:<org>/etl-sales-pipeline:environment:prod`),
así que solo el job de ese environment puede desplegar en prod. Si no está disponible: OAuth M2M con
`DATABRICKS_CLIENT_SECRET` como secreto del environment.

**Workflow `deploy.yml`** (push a `main`, tras el CI):

1. **Build una vez:** `poetry build` y se sube como artefacto; el mismo wheel va a staging y a prod.
2. **Staging** (`environment: staging`):
   `databricks bundle validate -t staging` → `databricks bundle deploy -t staging --var nova_spark_core_version=<lock>`
   → `databricks bundle run -t staging sales_bronze_ingestion` sobre datos de staging → comprobaciones de humo (el run
   termina en `SUCCESS`, la tabla tiene filas nuevas y el esquema esperado, incluidos `_ingested_at`/`_source_system`).
3. **Producción** (`environment: prod`, con la regla de aprobación según la tabla de §2.2):
   `bundle validate` + `bundle deploy -t prod`. El deploy actualiza en el sitio la definición del job y los wheels;
   la siguiente ejecución programada ya usa la nueva versión.
4. `concurrency` por entorno (un deploy a la vez), y tags en el job (`etl_version`, `nova_spark_core_version`,
   `git_sha`) para saber qué está corriendo.

**Rollback:** como el lock fija la librería, volver atrás es redeplegar el tag anterior de la ETL
(`git checkout v0.4.2 && databricks bundle deploy -t prod`) o revertir el PR. Ambos son reproducibles.

**`databricks.yml` propuesto** (solo cambia lo señalado en §0):

```yaml
bundle:
  name: etl-sales-pipeline

variables:
  nova_spark_core_version:
    description: Versión exacta de nova-spark-core, inyectada por el CI desde poetry.lock

artifacts:
  whl:
    type: whl
    build: poetry build

targets:
  dev:                                   # desarrollo personal
    mode: development
    default: true
    workspace:
      host: https://<dev-workspace>.cloud.databricks.com
  staging:                               # compartido, lo despliega el CI
    workspace:
      host: https://<staging-workspace>.cloud.databricks.com
    run_as:
      service_principal_name: <sp-staging-application-id>
  prod:
    mode: production
    workspace:
      host: https://<prod-workspace>.cloud.databricks.com
    run_as:
      service_principal_name: <sp-prod-application-id>

resources:
  jobs:
    sales_bronze_ingestion:
      name: "[${bundle.target}] Sales Incremental Ingestion"
      tags:
        nova_spark_core_version: ${var.nova_spark_core_version}
      job_clusters:                      # al nivel del job, no de la tarea
        - job_cluster_key: default_cluster
          new_cluster:
            spark_version: "14.3.x-scala2.12"   # fin de soporte 02/2027: planificar 15.4 LTS
            node_type_id: "i3.xlarge"
            num_workers: 2
      tasks:
        - task_key: ingest_sales
          job_cluster_key: default_cluster
          python_wheel_task:
            package_name: etl_sales
            entry_point: run_pipeline
          libraries:
            - pypi:
                package: nova-spark-core==${var.nova_spark_core_version}
            - whl: ./dist/*.whl
```

---

## 4. Observaciones fuera del alcance de la prueba

- `run_pipeline` relee **todo** `/mnt/landing/sales/` y hace `append` en cada ejecución, así que no es incremental y
  duplica datos. Lo natural sería Auto Loader (`cloudFiles`) con checkpoint, o como mínimo deduplicar con la nueva
  `RowHashRule` + `MERGE`. Además, los montajes `/mnt` (DBFS) están desaconsejados con Unity Catalog frente a
  Volumes / external locations.
- Poetry 2 avisa de que `[tool.poetry]` para metadatos está obsoleto: conviene migrar ambos `pyproject.toml` a la
  sección estándar `[project]` (PEP 621).
