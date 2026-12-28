---
name: databricks-pyspark-best-practices
description: Databricks PySpark coding standards and conventions to follow when writing or reviewing PySpark, SQL, or notebook code on Databricks. Read this skill before generating, editing, or reviewing PySpark code, Databricks notebooks, or Declarative Automation Bundle resources.
---

# Databricks PySpark Best Practices and Coding Conventions

Apply these standards when writing or reviewing PySpark code on Databricks. Every rule has a rationale: performance, portability across compute, security, or correctness. In code review, flag any violation of these rules as a concrete finding, citing the rule.

## 1. Compute compatibility: Spark Connect first

Serverless and Standard compute run Spark Connect. Code that reaches the JVM or RDD layer breaks there:

* Never use `sc`, `spark.sparkContext`, `spark._jvm`, `df.rdd`, `df._jdf`, or `input_file_name()`.
* Never use `/dbfs/`, `dbfs:/`, or `/mnt/` paths. Use Unity Catalog volume paths (`/Volumes/<catalog>/<schema>/<volume>/...`) or workspace paths (`/Workspace/...`).
* Prefer DataFrame and SQL APIs; anything expressible as columns, windows, or higher-order functions is portable.

## 2. Native expressions over UDFs

* Prefer native column, window, and SQL expressions over `udf`, `pandas_udf`, `mapInPandas`, `applyInPandas`, and Python row logic. UDFs are a last resort for logic with no Spark equivalent (external service, third-party library).
* Use `when`/`otherwise` for branching; `struct` expressions for multi-column row logic; higher-order functions (`filter`, `transform`, `exists`) for arrays/maps; built-in parsing/casting functions; ordered windows for cross-row math.

## 3. Keep data in Spark

* Read distributed data with `spark.read` / `spark.sql`, write with `df.write` / `saveAsTable`.
* Never round-trip distributed data through the driver: no `open()`/`os.listdir()`/`glob`/`json.load`/`pandas.read_*` over dataset files, no `df.toPandas().to_csv(...)`, no collecting then finishing the work with Python `sorted()`/`min()`/`max()`. Push selection, filtering, ordering, and limits into the DataFrame plan; `collect()` or `toPandas()` only when a local object is genuinely needed, after all Spark-side work is done.
* Prefer `display(df)` or `df.show(n, truncate=False)` for inspection. Scope exploration with `.limit()` and specific columns before broad scans; sample before full-table queries.

## 4. Incremental, idempotent ingestion (Delta / Auto Loader)

* Auto Loader (`cloudFiles`) for file streams; Delta for tables; always with a durable `checkpointLocation`. Never reprocess data without dedupe keys.
* Batch writes should be idempotent: `MERGE` once per run keyed on primary keys; `INSERT ... REPLACE WHERE` for known partition ranges; skip-if-empty guards for increments.
* Follow the landing/archive pattern where applicable: landing holds the current batch, history = union(archive, landing), and increments are computed against that history, never against a single file.
* Structured Streaming: `readStream` + `foreachBatch` or `trigger(availableNow=True)` with a `StreamingQuery` handle; no DStream/`StreamingContext`.

## 5. Credentials and secrets

* All credentials via `dbutils.secrets.get("<scope>", "<key>")` (this project: scope `healthcare`). Never hardcode passwords, AWS keys, or tokens in notebooks or scripts.
* External connections from notebooks: pip-install the client library pinned (`%pip install psycopg==X.Y.Z`), build clients in-cell, and pass secret values directly. Do not print or log secret values; check lengths, not contents.

## 6. Python style and notebook conventions

* PEP 8: 4-space indent, line length ≤ 100, two blank lines between top-level defs.
* `snake_case` for functions/variables, `UPPER_CASE` module constants, `PascalCase` classes, verb-first function names (`export_table_to_landing`, not `table_export`).
* Docstrings for every module and public function (`"""..."""`, triple-double quotes), `#` comments only for non-obvious logic.
* Notebooks: first cells hold configuration (constants, paths, credentials) as a single config block; cells run top-to-bottom without hidden state; explicit schemas over `inferSchema` for production reads; explicit casts over silent coercion.
* Verification: after any write, assert row counts / primary-key uniqueness / referential integrity with a query — an unverified write is incomplete.

## 7. Error handling and robustness

* Fail fast: validate inputs and preconditions up front; raise with actionable messages rather than silently continuing.
* `try/except` only around the specific failing call, catching the narrowest exception; never bare `except:` and never swallow-and-continue on data-loss paths.
* Poll loops compare enum `.value` or `str()`, never enum-object equality (e.g. `RunLifeCycleState.TERMINATED == "TERMINATED"` is silently False).
* No retries that hide real errors; one clear failure beats three muddy ones.

## 8. Declarative Automation Bundle (DAB) conventions

* Layout: source code in `src/` (`src/notebooks/...`, `src/scripts/...`), resource definitions in `resources/<type>/<name>.<type>.yml`, workflow files in `.github/workflows/`.
* Parameterize catalog/schema/warehouse with bundle `variables`; never hardcode environment names in resource files.
* `dev` target: mode `development` (source-linked, personal folder). `prod` target: mode `production`, own root_path. Always `bundle validate --strict --target <t>` before `bundle deploy --target <t>`.
* Job YAML: tasks with `depends_on` form the DAG explicitly; notebook paths relative to bundle root.

## Review rubric (for PR review)

When reviewing a diff, check in order: (1) Spark Connect violations (rule 1), (2) UDFs that have a native equivalent (rule 2), (3) driver-side data round trips (rule 3), (4) non-idempotent or unbounded writes (rule 4), (5) plaintext credentials (rule 5), (6) naming/style/structure (rule 6), (7) error-handling smells (rule 7), (8) DAB layout and hardcoding (rule 8). Report each finding with the rule number, the file/hunk, and a suggested fix.
