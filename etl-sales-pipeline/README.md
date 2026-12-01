# etl-sales-pipeline

Ingesta de ventas a la capa Bronze (`bronze.sales`) sobre Databricks, usando `nova-spark-core`.

## Tests en local

Requisitos: Python 3.10 (como Databricks Runtime 14.3 LTS), Java 17 y Poetry 2.x. De momento la dependencia
con la librería es por `path` a la carpeta hermana `../nova-spark-core` de este mismo repositorio.

```bash
poetry env use python3.10
poetry install
export PYSPARK_PYTHON="$(poetry env info -p)/bin/python"   # workers de Spark con el Python del venv
poetry run pytest tests/unit tests/e2e
```

## Automatización de dependencias y despliegue

El diseño (Parte 3 de la prueba) está en
[`docs/parte-3-propagacion-y-despliegue.md`](docs/parte-3-propagacion-y-despliegue.md): detección y actualización
de `nova-spark-core`, control de retrocompatibilidad (PATCH/MINOR frente a MAJOR) y despliegue con Databricks Asset
Bundles. También incluye los problemas encontrados en el `pyproject.toml` y el `databricks.yml` actuales y cómo
corregirlos.
