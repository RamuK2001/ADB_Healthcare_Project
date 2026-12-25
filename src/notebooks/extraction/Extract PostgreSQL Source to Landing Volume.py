# Databricks notebook source
# DBTITLE 1,Extract PostgreSQL Source Data to Landing Volume
# MAGIC %md
# MAGIC # Extract PostgreSQL Source Data to Landing Volume
# MAGIC
# MAGIC Extracts the four PostgreSQL source datasets (patients, practitioners, appointments, patient_visits) from the AWS RDS database and lands one timestamped CSV batch per dataset in the `dev_healthcare_uc` volume under `landing/postgresql/`, following the "Source Datasets and File Formats" and "Unity Catalog Volume layout" sections of the *Healthcare Databricks Project Technical Overview* document. Exports are incremental: only rows whose primary key is not already present in the archived + landed history are exported, empty increments are skipped, and the previous landing batch is moved to `archive/postgresql/<dataset>/` so each landing folder always holds exactly one batch. On a fresh start (no landed history yet), the first run exports every row currently in RDS. Downstream Auto Loader ingestion should monitor the landing dataset folders only — never the archive paths.

# COMMAND ----------

# DBTITLE 1,Install psycopg
# MAGIC %pip install psycopg==3.3.10 psycopg-binary==3.3.10
# MAGIC # (unquoted, pinned requirements: the serverless job environment pre-installer
# MAGIC #  rejects quoted requirements like "psycopg[binary]" with ERROR_INVALID_REQUIREMENT)

# COMMAND ----------

# DBTITLE 1,Configure and connect to AWS RDS
import psycopg

# AWS RDS configuration — the master password is read from the 'healthcare' secret scope (demo creds: rotate afterwards!)
RDS_HOST = "database-1.cf4yeiiu2q42.ap-south-1.rds.amazonaws.com"  # instance endpoint
RDS_PORT = 5432
RDS_DB = "postgres"
RDS_USER = "postgres"
RDS_PASSWORD = dbutils.secrets.get("healthcare", "rds_password")
conn = psycopg.connect(host=RDS_HOST, port=RDS_PORT, dbname=RDS_DB, user=RDS_USER,
                        password=RDS_PASSWORD, sslmode="require", connect_timeout=15)
with conn.cursor() as cur:
    cur.execute("SELECT current_database(), current_user")
    print("Connected to AWS RDS:", cur.fetchone())

# COMMAND ----------

# DBTITLE 1,Export helper
import csv
import io
from datetime import date, datetime, timezone

VOLUME_BASE = "/Volumes/workspace/default/dev_healthcare_uc"
PK = {"patients": "patient_id", "practitioners": "practitioner_id",
      "appointments": "appointment_id", "patient_visits": "visit_id"}

# Column lists per the document's proposed source schemas (§6.1)
DATASET_COLUMNS = {
    "patients": ["patient_id", "first_name", "last_name", "date_of_birth", "gender", "phone",
                 "email", "city", "state", "postal_code", "registration_date", "updated_at"],
    "practitioners": ["practitioner_id", "first_name", "last_name", "specialty", "department_id",
                      "license_number", "active_flag", "updated_at"],
    "appointments": ["appointment_id", "patient_id", "practitioner_id", "department_id",
                     "scheduled_start", "scheduled_end", "appointment_status", "booking_channel",
                     "created_at", "updated_at"],
    "patient_visits": ["visit_id", "patient_id", "practitioner_id", "department_id",
                       "appointment_id", "visit_start", "visit_end", "visit_type", "visit_status",
                       "diagnosis_code", "discharge_disposition", "updated_at"],
}


def safe_ls(path):
    """List a volume folder, returning [] when it does not exist (yet)."""
    try:
        return dbutils.fs.ls(path)
    except Exception:
        return []


def landed_history(table_name):
    """Union of all archived + current landing batches for a dataset (its full
    landed history), or None when nothing has ever been landed yet (fresh start)."""
    paths = [f.path for group in ("archive", "landing")
             for f in safe_ls(f"{VOLUME_BASE}/{group}/postgresql/{table_name}")
             if f.path.endswith(".csv")]
    return spark.read.csv(paths, header=True) if paths else None


def export_table_to_landing(table_name):
    """Export only NEW rows (PKs not in any landed batch) to a timestamped CSV batch in
    landing/postgresql/<table>/, then move the previous landing batch to the per-dataset
    archive folder so landing always holds exactly one batch per dataset."""
    columns = DATASET_COLUMNS[table_name]
    pk = PK[table_name]
    history = landed_history(table_name)
    landed_pks = {r[pk] for r in history.select(pk).collect()} if history is not None else set()

    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerow(columns)
    rows = 0
    with conn.cursor(name=f"export_{table_name}") as cur:  # server-side cursor streams rows
        cur.itersize = 2000
        cur.execute(f"SELECT {', '.join(columns)} FROM public.{table_name} ORDER BY 1")
        for record in cur:
            if record[0] in landed_pks:
                continue  # already landed in a previous batch — never export it twice
            writer.writerow(["" if v is None
                             else (v.isoformat(sep=" ") if isinstance(v, datetime)
                                  else v.isoformat()) if isinstance(v, (datetime, date))
                             else str(v) for v in record])
            rows += 1

    if rows == 0:
        print(f"{table_name}: no new rows since the last batch — skipping")
        return {"table": table_name, "path": None, "rows": 0}

    batch_ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M")
    output_path = f"{VOLUME_BASE}/landing/postgresql/{table_name}/{table_name}_batch_{batch_ts}.csv"
    dbutils.fs.put(output_path, buf.getvalue(), overwrite=True)
    print(f"{table_name}: exported {rows} new rows -> {output_path}")

    # Move the previous landing batch (if any) to archive so Auto Loader, which watches
    # landing only, never double-loads rows and joins never see duplicate PKs in landing.
    # Compare on file names: dbutils.fs.ls paths carry a dbfs:/ prefix, so comparing raw
    # paths against the /Volumes/... output_path never excludes the new batch.
    landing_folder = f"{VOLUME_BASE}/landing/postgresql/{table_name}"
    new_name = output_path.rsplit("/", 1)[-1]
    previous = [f for f in dbutils.fs.ls(landing_folder)
                if f.path.endswith(".csv") and f.name != new_name]
    if previous:
        archive_folder = f"{VOLUME_BASE}/archive/postgresql/{table_name}"
        dbutils.fs.mkdirs(archive_folder)
        for f in previous:
            dbutils.fs.mv(f.path, f"{archive_folder}/{f.name}")
            print(f"{table_name}: archived previous batch {f.name}")
    return {"table": table_name, "path": output_path, "rows": rows}


landed = {}

# COMMAND ----------

# DBTITLE 1,Export patients
landed["patients"] = export_table_to_landing("patients")

# COMMAND ----------

# DBTITLE 1,Export practitioners
landed["practitioners"] = export_table_to_landing("practitioners")

# COMMAND ----------

# DBTITLE 1,Export appointments
landed["appointments"] = export_table_to_landing("appointments")

# COMMAND ----------

# DBTITLE 1,Export patient_visits
landed["patient_visits"] = export_table_to_landing("patient_visits")

# COMMAND ----------

# DBTITLE 1,Verify landed CSV files
# Independent verification: read the FULL history (archive + landing) per dataset and
# check headers, PK uniqueness across all batches ever landed, and FK consistency.
for table_name, info in landed.items():
    history = landed_history(table_name)
    if history is None:
        assert info["rows"] == 0, f"{table_name}: no landed history but a batch was written?"
        print(f"OK {table_name}: nothing ever landed (empty history)")
        continue
    assert history.columns == DATASET_COLUMNS[table_name], \
        f"{table_name}: header mismatch {history.columns}"
    total = history.count()
    distinct = history.select(PK[table_name]).distinct().count()
    assert total == distinct, f"{table_name}: duplicate PKs across batches ({total} rows vs {distinct} distinct)"
    if info["rows"] > 0:
        batch_df = spark.read.csv(info["path"], header=True)
        assert batch_df.count() == info["rows"], f"{table_name}: batch row-count mismatch"
        print(f"OK {table_name}: history {total} rows (new batch +{info['rows']}), PKs unique, header matches")
    else:
        print(f"OK {table_name}: no new batch this run; history {total} rows, PKs unique, header matches")

# Landing must hold at most one CSV per dataset so Auto Loader never double-loads rows;
# prior batches live under archive/postgresql/<dataset>/, which Auto Loader never monitors.
for table_name in landed:
    csvs = [f.path for f in dbutils.fs.ls(f"{VOLUME_BASE}/landing/postgresql/{table_name}")
            if f.path.endswith(".csv")]
    assert len(csvs) <= 1, f"{table_name}: landing holds multiple batches: {csvs}"

# Cross-dataset FK consistency across the full history (walk-in visits may have a NULL appointment_id)
appts = landed_history("appointments")
visits = landed_history("patient_visits")
patients_df = landed_history("patients").select("patient_id")
practitioners_df = landed_history("practitioners").select("practitioner_id")
appointments_df = appts.select("appointment_id")

orphan_appts = (appts.join(patients_df, "patient_id", "left_anti").count()
                + appts.join(practitioners_df, "practitioner_id", "left_anti").count())
orphan_visits = (visits.join(patients_df, "patient_id", "left_anti").count()
                 + visits.join(practitioners_df, "practitioner_id", "left_anti").count()
                 + visits.filter("appointment_id IS NOT NULL AND appointment_id != ''")
                         .join(appointments_df, "appointment_id", "left_anti").count())
assert orphan_appts == 0 and orphan_visits == 0, \
    f"FK violations: appointments={orphan_appts}, visits={orphan_visits}"
print(f"FK consistency OK across archive+landing history: appointments/visits -> patients/practitioners/appointments")

print(f"\nAll {len(landed)} PostgreSQL datasets verified: landing holds only the latest batch, full history joinable.")