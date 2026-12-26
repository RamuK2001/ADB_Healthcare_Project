# Databricks notebook source
# MAGIC %md
# MAGIC # Healthcare Landing KPI Analysis
# MAGIC
# MAGIC Builds temp views over the full landed history (archive + landing) of the healthcare sources in the `dev_healthcare_uc` volume — patients, practitioners, appointments, patient_visits (PostgreSQL), departments, claims, payments (AWS S3) and FHIR observations — then runs six SQL KPI queries. The final section triggers an incremental refresh (synthetic generators + extractions) so the same KPIs can be re-tested against the latest data.
# MAGIC
# MAGIC **Source control:** this notebook lives in the `ADB_Healthcare_Project` GitHub repo and is deployed to workspace targets by the `healthcare_project` DAB (dev target: source-linked to the Git folder; prod target: copies under `/Shared/healthcare-prod`).

# COMMAND ----------

# DBTITLE 1,Create temp views from full landed history
# Build temp views over the FULL landed history (archive + landing) of every healthcare
# source dataset in the dev_healthcare_uc volume, with proper types for SQL analytics.
# Each landing folder holds only the latest increment batch, so the union with archive
# gives the complete dataset for joins - same pattern the extraction notebooks verify with.
import json
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

VOLUME_BASE = "/Volumes/workspace/default/dev_healthcare_uc"
OBS_ARCHIVE_DIR = f"{VOLUME_BASE}/archive/fhirrestapi/observations"
OBS_LANDING_DIR = f"{VOLUME_BASE}/landing/fhirrestapi/observations"

def safe_ls(path):
    """List a volume folder, returning [] when it does not exist."""
    try:
        return dbutils.fs.ls(path)
    except Exception:
        return []

def history_paths(source, dataset):
    """All CSV batches ever landed (archive + landing) for one dataset."""
    return [f.path for group in ("archive", "landing")
            for f in safe_ls(f"{VOLUME_BASE}/{group}/{source}/{dataset}")
            if f.path.endswith(".csv")]

# Temp view name -> source group in the volume
CSV_VIEWS = {
    "patients": "postgresql", "practitioners": "postgresql",
    "appointments": "postgresql", "patient_visits": "postgresql",
    "departments": "aws", "claims": "aws", "payments": "aws",
}

# Columns needing explicit casts (everything else stays a string)
CSV_CASTS = {
    "patients": {"date_of_birth": "date", "registration_date": "date", "updated_at": "timestamp"},
    "practitioners": {"active_flag": "boolean", "updated_at": "timestamp"},
    "appointments": {"scheduled_start": "timestamp", "scheduled_end": "timestamp",
                     "created_at": "timestamp", "updated_at": "timestamp"},
    "patient_visits": {"visit_start": "timestamp", "visit_end": "timestamp", "updated_at": "timestamp"},
    "departments": {"active_flag": "boolean", "established_date": "date", "updated_at": "timestamp"},
    "claims": {"service_date": "date", "claim_amount": "decimal(12,2)",
               "submitted_date": "date", "updated_at": "timestamp"},
    "payments": {"payment_date": "date", "amount_paid": "decimal(12,2)", "updated_at": "timestamp"},
}

def create_observations_view():
    """Parse every landed FHIR Bundle batch (archive + landing) into the
    observations temp view, deduplicated by observation id — consecutive
    fetches overlap by design, so the union of batches is the dataset."""
    batch_paths = [f.path for group_dir in (OBS_ARCHIVE_DIR, OBS_LANDING_DIR)
                   for f in safe_ls(group_dir) if f.path.endswith(".json")]
    assert batch_paths, "observations: no landed batch files found in archive or landing"
    rows, seen_ids = [], set()
    for path in batch_paths:
        stored = json.loads(dbutils.fs.head(path, 10 * 1024 * 1024))
        for entry in stored["entry"]:
            o = entry["resource"]
            if o["id"] in seen_ids:
                continue
            seen_ids.add(o["id"])
            vq = o.get("valueQuantity", {})
            raw_value = vq.get("value")
            try:
                value_numeric = float(raw_value) if raw_value is not None else None
            except (TypeError, ValueError):
                value_numeric = None
            rows.append((
                o["id"],
                o["subject"]["reference"].split("/")[-1],
                (o.get("encounter", {}).get("reference") or "").split("/")[-1] or None,
                (o.get("performer", [{}])[0].get("reference") or "").split("/")[-1] or None,
                o["code"]["coding"][0]["code"],
                o["code"]["coding"][0]["display"],
                value_numeric,
                o.get("valueString"),
                vq.get("unit"),
                o.get("effectiveDateTime"),
                o["status"],
            ))
    schema = StructType([
        StructField("observation_id", StringType()),
        StructField("patient_id", StringType()),
        StructField("visit_id", StringType()),
        StructField("practitioner_id", StringType()),
        StructField("observation_code", StringType()),
        StructField("observation_display", StringType()),
        StructField("value_numeric", DoubleType()),
        StructField("value_text", StringType()),
        StructField("unit", StringType()),
        StructField("effective_at", StringType()),
        StructField("status", StringType()),
    ])
    df = spark.createDataFrame(rows, schema=schema).withColumn(
        "effective_at", F.to_timestamp("effective_at"))
    df.createOrReplaceTempView("observations")
    return df.count()

def create_all_temp_views():
    """(Re)build every temp view from the current landed files; returns row counts."""
    counts = {}
    for name, group in CSV_VIEWS.items():
        paths = history_paths(group, name)
        assert paths, f"{name}: no landed CSV history found under {VOLUME_BASE}"
        df = spark.read.csv(paths, header=True)
        casts = CSV_CASTS.get(name, {})
        cols = [F.col(c).cast(casts[c]).alias(c) if c in casts else F.col(c) for c in df.columns]
        df.select(*cols).createOrReplaceTempView(name)
        counts[name] = df.count()
    counts["observations"] = create_observations_view()
    return counts

ALL_VIEWS = list(CSV_VIEWS) + ["observations"]
view_counts = create_all_temp_views()
print("Temp views created from full landed history (archive + landing):")
for name in ALL_VIEWS:
    print(f"  {name:<16} {view_counts[name]:>8,} rows")

# COMMAND ----------

# DBTITLE 1,KPIs section
# MAGIC %md
# MAGIC ## KPIs (SQL)
# MAGIC
# MAGIC Each query joins the temp views and aggregates a business KPI. Re-run these cells after the incremental refresh below to test the same KPIs with the latest data.

# COMMAND ----------

# DBTITLE 1,KPI 1: Claims by department
# MAGIC %sql
# MAGIC -- KPI 1 — Claims volume and value by department (claims joined to departments)
# MAGIC SELECT d.department_id,
# MAGIC        d.department_name,
# MAGIC        d.department_specialty,
# MAGIC        COUNT(DISTINCT c.claim_id)    AS claim_count,
# MAGIC        ROUND(SUM(c.claim_amount), 2) AS total_claim_amount,
# MAGIC        ROUND(AVG(c.claim_amount), 2) AS avg_claim_amount
# MAGIC FROM claims c
# MAGIC JOIN departments d
# MAGIC   ON c.department_id = d.department_id
# MAGIC GROUP BY d.department_id, d.department_name, d.department_specialty
# MAGIC ORDER BY total_claim_amount DESC

# COMMAND ----------

# DBTITLE 1,KPI 2: Collection rate by payer
# MAGIC %sql
# MAGIC -- KPI 2 — Payment collection rate by payer and claim status (payments joined to claims)
# MAGIC SELECT c.payer_name,
# MAGIC        c.claim_status,
# MAGIC        COUNT(DISTINCT c.claim_id)                                         AS claim_count,
# MAGIC        ROUND(SUM(c.claim_amount), 2)                                     AS total_billed,
# MAGIC        ROUND(SUM(p.amount_paid), 2)                                      AS total_paid,
# MAGIC        ROUND(SUM(p.amount_paid) / NULLIF(SUM(c.claim_amount), 0) * 100, 1) AS collection_rate_pct,
# MAGIC        ROUND(SUM(c.claim_amount) - SUM(p.amount_paid), 2)                 AS outstanding_amount
# MAGIC FROM claims c
# MAGIC JOIN payments p
# MAGIC   ON p.claim_id = c.claim_id
# MAGIC GROUP BY c.payer_name, c.claim_status
# MAGIC ORDER BY total_billed DESC

# COMMAND ----------

# DBTITLE 1,KPI 3: Visit activity by specialty
# MAGIC %sql
# MAGIC -- KPI 3 — Visit activity and average duration by specialty
# MAGIC -- (patient_visits joined to practitioners and departments)
# MAGIC SELECT d.department_specialty,
# MAGIC        pr.specialty                                                         AS practitioner_specialty,
# MAGIC        COUNT(DISTINCT v.visit_id)                                          AS visit_count,
# MAGIC        COUNT(DISTINCT v.practitioner_id)                                    AS practitioner_count,
# MAGIC        ROUND(AVG((unix_timestamp(v.visit_end) - unix_timestamp(v.visit_start)) / 60.0), 1) AS avg_visit_minutes
# MAGIC FROM patient_visits v
# MAGIC JOIN practitioners pr ON v.practitioner_id = pr.practitioner_id
# MAGIC JOIN departments d   ON v.department_id = d.department_id
# MAGIC GROUP BY d.department_specialty, pr.specialty
# MAGIC ORDER BY visit_count DESC

# COMMAND ----------

# DBTITLE 1,KPI 4: Appointment performance
# MAGIC %sql
# MAGIC -- KPI 4 — Appointment performance by department, status and booking channel
# MAGIC SELECT d.department_name,
# MAGIC        a.appointment_status,
# MAGIC        a.booking_channel,
# MAGIC        COUNT(DISTINCT a.appointment_id) AS appointment_count
# MAGIC FROM appointments a
# MAGIC JOIN departments d ON a.department_id = d.department_id
# MAGIC GROUP BY d.department_name, a.appointment_status, a.booking_channel
# MAGIC ORDER BY d.department_name, appointment_count DESC

# COMMAND ----------

# DBTITLE 1,KPI 5: FHIR observation profile
# MAGIC %sql
# MAGIC -- KPI 5 — FHIR observation profile: top observation types and status mix
# MAGIC SELECT o.observation_display,
# MAGIC        o.observation_code,
# MAGIC        COUNT(*)                                                                       AS observation_count,
# MAGIC        ROUND(AVG(o.value_numeric), 2)                                                 AS avg_value,
# MAGIC        MAX(o.unit)                                                                    AS unit,
# MAGIC        ROUND(100.0 * SUM(CASE WHEN o.status = 'final' THEN 1 ELSE 0 END) / COUNT(*), 1) AS final_pct
# MAGIC FROM observations o
# MAGIC GROUP BY o.observation_display, o.observation_code
# MAGIC ORDER BY observation_count DESC
# MAGIC LIMIT 25

# COMMAND ----------

# DBTITLE 1,KPI 6: Observation integration coverage
# MAGIC %sql
# MAGIC -- KPI 6 — FHIR observation integration across the warehouse entities, via the
# MAGIC -- natural patient_id join. The FHIR fetch notebook pins its search to the same
# MAGIC -- subject ids that the RDS generator seeds as warehouse patients (patient_id ==
# MAGIC -- FHIR subject id), so observations join patients directly on patient_id — no
# MAGIC -- bridge mapping needed. This KPI profiles each FHIR subject's observation
# MAGIC -- volume against its patient's clinical footprint (visits, practitioners seen,
# MAGIC -- departments visited, appointments) and financial footprint (claims, payments,
# MAGIC -- collection rate) — joining observations with all 7 other temp views.
# MAGIC WITH obs_per_subject AS (
# MAGIC     SELECT patient_id AS fhir_subject, COUNT(*) AS observation_count
# MAGIC     FROM observations
# MAGIC     GROUP BY patient_id
# MAGIC ),
# MAGIC visit_footprint AS (
# MAGIC     SELECT v.patient_id,
# MAGIC            COUNT(DISTINCT v.visit_id)        AS visits,
# MAGIC            COUNT(DISTINCT v.practitioner_id)  AS practitioners_seen,
# MAGIC            COUNT(DISTINCT v.department_id)    AS departments_visited
# MAGIC     FROM patient_visits v
# MAGIC     GROUP BY v.patient_id
# MAGIC ),
# MAGIC appt_footprint AS (
# MAGIC     SELECT a.patient_id, COUNT(DISTINCT a.appointment_id) AS appointments
# MAGIC     FROM appointments a
# MAGIC     GROUP BY a.patient_id
# MAGIC ),
# MAGIC claim_footprint AS (
# MAGIC     SELECT c.patient_id,
# MAGIC            COUNT(DISTINCT c.claim_id)    AS claims,
# MAGIC            ROUND(SUM(c.claim_amount), 2) AS total_billed
# MAGIC     FROM claims c
# MAGIC     GROUP BY c.patient_id
# MAGIC ),
# MAGIC payment_footprint AS (
# MAGIC     SELECT c.patient_id,
# MAGIC            COUNT(DISTINCT pay.payment_id) AS payments,
# MAGIC            ROUND(SUM(pay.amount_paid), 2)  AS total_paid
# MAGIC     FROM payments pay
# MAGIC     JOIN claims c ON pay.claim_id = c.claim_id
# MAGIC     GROUP BY c.patient_id
# MAGIC )
# MAGIC SELECT o.fhir_subject,
# MAGIC        CONCAT(p.first_name, ' ', p.last_name) AS patient_name,
# MAGIC        o.observation_count,
# MAGIC        COALESCE(vf.visits, 0)               AS visits,
# MAGIC        COALESCE(vf.practitioners_seen, 0)   AS practitioners_seen,
# MAGIC        COALESCE(vf.departments_visited, 0) AS departments_visited,
# MAGIC        COALESCE(af.appointments, 0)         AS appointments,
# MAGIC        COALESCE(cf.claims, 0)              AS claims,
# MAGIC        cf.total_billed,
# MAGIC        COALESCE(pf.payments, 0)            AS payments,
# MAGIC        pf.total_paid,
# MAGIC        ROUND(COALESCE(pf.total_paid, 0) / NULLIF(cf.total_billed, 0) * 100, 1) AS collection_rate_pct
# MAGIC FROM obs_per_subject o
# MAGIC JOIN patients p                ON p.patient_id = o.fhir_subject
# MAGIC LEFT JOIN visit_footprint    vf ON vf.patient_id = o.fhir_subject
# MAGIC LEFT JOIN appt_footprint      af ON af.patient_id = o.fhir_subject
# MAGIC LEFT JOIN claim_footprint     cf ON cf.patient_id = o.fhir_subject
# MAGIC LEFT JOIN payment_footprint   pf ON pf.patient_id = o.fhir_subject
# MAGIC ORDER BY o.observation_count DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC Select * from patients where patient_id like "586%"

# COMMAND ----------

# DBTITLE 1,Incremental refresh section
# MAGIC %md
# MAGIC ## Incremental refresh — trigger the project notebooks and re-test
# MAGIC
# MAGIC Runs the five project notebooks in order as a one-shot Lakeflow Jobs run (notebook tasks): the FHIR fetch first (it lands new observations from the public FHIR API, and their distinct subject ids are what the RDS generator seeds as new patients), then the RDS generator, the PostgreSQL extraction, the S3 generator, and the S3 extraction — each step consumes the previous one's output, so the order matters. The extractions land the new increments in the `dev_healthcare_uc` volume. A chained jobs run (not `dbutils.notebook.run`) is used so the refresh is one orchestrated run with per-task status; the psycopg notebooks' `%pip` requirements are pinned unquoted, as the serverless environment pre-installer requires. The cell polls the run to completion (the chain takes ~35–45 minutes), then the temp views are rebuilt from the refreshed files and per-view row counts are compared before/after. After it finishes, re-run the six KPI cells above to test the same KPIs with the latest data.

# COMMAND ----------

# DBTITLE 1,Trigger incremental refresh and rebuild views
# Trigger incremental data insertion via a one-shot Lakeflow Jobs run.
# Running the notebooks as chained job tasks executes their %pip cells as
# notebook-scoped libraries. The psycopg notebooks pin unquoted requirements,
# which the serverless environment pre-installer requires: the first attempt
# (2026-12-23) failed because "psycopg[binary]" was quoted — the pre-installer
# rejected it with ERROR_INVALID_REQUIREMENT.
# Run order: FHIR fetch first (it lands new observations, whose distinct subject
# ids are what the RDS generator seeds as new patients) -> RDS generator ->
# PostgreSQL extraction -> S3 generator -> S3 extraction.
import time
from datetime import datetime, timedelta

from databricks.sdk import WorkspaceClient
from databricks.sdk.service import jobs as jobs_svc

PROJECT = "/Users/ramukarnati2001@gmail.com/Healthcare Data Project"
REFRESH_TASKS = [
    ("fetch_fhir",   f"{PROJECT}/source-data/Fetch FHIR Observations from Public API"),
    ("generate_rds", f"{PROJECT}/source-data/Generate Synthetic AWS RDS Source Data"),
    ("extract_pg",   f"{PROJECT}/extraction/Extract PostgreSQL Source to Landing Volume"),
    ("generate_s3",  f"{PROJECT}/source-data/Generate Synthetic AWS Source Data and Upload to S3"),
    ("extract_s3",   f"{PROJECT}/extraction/Extract AWS S3 Source to Landing Volume"),
]

tasks = [
    jobs_svc.SubmitTask(
        task_key=key,
        notebook_task=jobs_svc.NotebookTask(notebook_path=path),
        depends_on=[jobs_svc.TaskDependency(task_key=REFRESH_TASKS[i - 1][0])] if i else [],
    )
    for i, (key, path) in enumerate(REFRESH_TASKS)
]

before_counts = {name: spark.table(name).count() for name in ALL_VIEWS}

w = WorkspaceClient()
run_id = w.jobs.submit(
    run_name="Healthcare incremental refresh (KPI notebook)", tasks=tasks,
).run_id
print("Submitted one-shot job run", run_id, "with tasks:", [key for key, _ in REFRESH_TASKS])

# Poll the run instead of using .result(): the SDK waiter gives up after 20 minutes,
# but generate_rds alone takes ~30 minutes, so the chain needs a longer wait.
MAX_WAIT_MINUTES = 90
deadline = datetime.now() + timedelta(minutes=MAX_WAIT_MINUTES)
while True:
    run = w.jobs.get_run(run_id)
    task_states = {
        t.task_key: (t.state.result_state or t.state.life_cycle_state)
        for t in (run.tasks or [])
        if t.state.life_cycle_state != "PENDING"
    }
    print(f"[{datetime.now():%H:%M:%S}] run: {run.state.life_cycle_state} | "
          + ", ".join(f"{k}={v}" for k, v in task_states.items()))
    if run.state.life_cycle_state == "TERMINATED":
        break
    if datetime.now() > deadline:
        raise TimeoutError(
            f"Run {run_id} still {run.state.life_cycle_state} after {MAX_WAIT_MINUTES} minutes — "
            "check its progress in the Jobs UI, then rebuild the views below once it succeeds.")
    time.sleep(60)

for t in (run.tasks or []):
    print(f"  {t.task_key:<14} {t.state.result_state or t.state.life_cycle_state}")

if run.state.result_state != jobs_svc.RunResultState.SUCCESS:
    failed = [t.task_key for t in (run.tasks or [])
              if t.state.result_state == jobs_svc.RunResultState.FAILED]
    raise RuntimeError(
        f"Incremental refresh job run {run_id} failed (tasks: {failed}) — "
        "inspect its output in the Jobs UI.")

# Rebuild the temp views from the refreshed landed files (archive + landing)
after_counts = create_all_temp_views()

print("\nTemp view row counts after the incremental refresh:")
print(f"{'view':<16}{'before':>10}{'after':>10}{'delta':>10}")
for name in ALL_VIEWS:
    delta = after_counts[name] - before_counts[name]
    print(f"{name:<16}{before_counts[name]:>10,}{after_counts[name]:>10,}{delta:>+10,}")
