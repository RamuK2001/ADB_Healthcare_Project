# Databricks notebook source
# DBTITLE 1,Generate Synthetic AWS RDS Source Data
# MAGIC %md
# MAGIC # Generate Synthetic AWS RDS Source Data
# MAGIC
# MAGIC Appends `NUM_NEW_ROWS` new synthetic rows to the practitioners, appointments, and patient_visits tables in the AWS RDS database, and seeds **patients dynamically from the FHIR API**, per the "Source Datasets and File Formats" section of the *Healthcare Databricks Project Technical Overview* document. The generator is incremental and idempotent: synthetic ID numbering continues from the current MAX(id) in RDS (PRAC-/APT-/VIS-*), new appointments and visits reference existing plus newly generated parents (including the FHIR subject-patients), and inserts use ON CONFLICT DO NOTHING so re-runs never clash with existing primary keys. Patients are seeded dynamically: one patient per subject id found in the landed observations history (archive + landing batches) that is not yet in RDS, with patient_id exactly equal to the FHIR subject id and locally synthesized demographics, so landed FHIR observations join the warehouse naturally on patient_id. Run order for an increment cycle: the FHIR fetch notebook first (it lands the observations that discover new subjects), then this notebook, then "Extract PostgreSQL Source to Landing Volume", then the S3 generator and extractor — that keeps the AWS datasets referentially consistent with PostgreSQL. Synthetic data only.

# COMMAND ----------

# DBTITLE 1,Install psycopg
# MAGIC %pip install psycopg==3.3.10

# COMMAND ----------

# DBTITLE 1,AWS RDS connection configuration
# AWS RDS configuration — the master password is read from the 'healthcare' secret scope (demo creds: rotate afterwards!)
RDS_HOST = "database-1.cf4yeiiu2q42.ap-south-1.rds.amazonaws.com"  # instance endpoint
RDS_PORT = 5432
RDS_DB = "postgres"
RDS_USER = "postgres"
RDS_PASSWORD = dbutils.secrets.get("healthcare", "rds_password")

NUM_NEW_ROWS = 2000  # new rows appended per table on each run (set lower for a quick test)

# FHIR observations history location — patients are seeded dynamically from the
# distinct subject ids found across every landed observation batch (archive + landing).
VOLUME_BASE = "/Volumes/workspace/default/dev_healthcare_uc"
OBS_ARCHIVE_DIR = f"{VOLUME_BASE}/archive/fhirrestapi/observations"
OBS_LANDING_DIR = f"{VOLUME_BASE}/landing/fhirrestapi/observations"

def have_credentials():
    return not RDS_PASSWORD.startswith("<PASTE")

print(f"Target: {RDS_HOST}:{RDS_PORT}/{RDS_DB} (user {RDS_USER})")
print("Password configured:", have_credentials())

# COMMAND ----------

# DBTITLE 1,Connect to AWS RDS
import psycopg

assert have_credentials(), "Paste the RDS master password in the configuration cell first."
conn = psycopg.connect(host=RDS_HOST, port=RDS_PORT, dbname=RDS_DB, user=RDS_USER,
                        password=RDS_PASSWORD, sslmode="require", connect_timeout=15)
with conn.cursor() as cur:
    cur.execute("SELECT version()")
    print("Connected:", cur.fetchone()[0][:80])
    cur.execute("SELECT current_database(), current_user")
    print("db/user:", cur.fetchone())

# COMMAND ----------

# DBTITLE 1,Synthetic data generator (seed 20261220)
import json
import random
from datetime import datetime, timedelta, timezone

# Incremental generator: ID numbering continues from the current MAX(id) in
# RDS, so every run appends brand-new rows and never collides with existing
# primary keys. New appointments/visits draw their parents from existing DB
# rows plus this run's new rows, keeping every FK intact.
NOW = datetime.now(timezone.utc)  # fresh run time for each increment
START = NOW - timedelta(days=730)
random.seed(int(NOW.timestamp()))

FIRST = ["James","Mary","Robert","Patricia","John","Jennifer","Michael","Linda","David","Elizabeth",
         "William","Barbara","Richard","Susan","Joseph","Jessica","Thomas","Sarah","Charles","Karen",
         "Aisha","Wei","Carlos","Priya","Ahmed","Sofia","Marcus","Elena","Hiro","Amara"]
LAST = ["Smith","Johnson","Williams","Brown","Jones","Garcia","Miller","Davis","Rodriguez","Martinez",
        "Hernandez","Lopez","Gonzalez","Wilson","Anderson","Thomas","Taylor","Moore","Jackson","Martin",
        "Lee","Perez","Thompson","White","Harris","Sanchez","Clark","Ramirez","Lewis","Walker"]
CITY = [("Springfield","IL","62701"),("Riverton","WY","82501"),("Franklin","TN","37064"),("Georgetown","TX","78626"),
        ("Clinton","MS","39056"),("Salem","OR","97301"),("Madison","WI","53701"),("Auburn","AL","36830"),
        ("Fairview","NJ","07022"),("Millbrook","NY","12545"),("Dover","DE","19901"),("Bristol","CT","06010")]
SPECIALTY = ["Cardiology","Oncology","Pediatrics","Orthopedics","Neurology","Family Medicine",
             "Internal Medicine","Emergency Medicine","Dermatology","Psychiatry","Radiology","Endocrinology"]
DEPTS = [f"DEPT-{i+1:03d}" for i in range(len(SPECIALTY))]
APPT_STATUS = ["scheduled","completed","cancelled","no_show","rescheduled"]
BOOKING = ["phone","online","walk_in","referral"]
VISIT_TYPE = ["in_person","telehealth","follow_up","emergency","procedure"]
VISIT_STATUS = ["completed","in_progress","cancelled"]
DISPOSITION = ["home","transferred","referred","long_term_care","against_medical_advice",None]
DIAGNOSES = ["E11.9","I10","J06.9","M54.5","E66.9","R05","N39.0","K21.9","H52.4","Z00.0",
             "F41.1","E78.5","M79.604","R07.9","J45.909","I50.9","N18.9","G43.909","L03.90","D64.9"]

TABLES = ["patients", "practitioners", "appointments", "patient_visits"]
PK = {"patients": "patient_id", "practitioners": "practitioner_id",
      "appointments": "appointment_id", "patient_visits": "visit_id"}

def rand_dt(lo, hi):
    if hi <= lo:
        return hi
    delta = int((hi - lo).total_seconds())
    return lo + timedelta(seconds=random.randint(0, delta))

def table_exists(t):
    with conn.cursor() as cur:
        cur.execute("SELECT 1 FROM information_schema.tables "
                    "WHERE table_schema = 'public' AND table_name = %s", (t,))
        return cur.fetchone() is not None

# Snapshot current DB state: existing row counts and FK parent ID pools.
PRE_COUNTS, EXISTING_IDS = {}, {}
for t in TABLES:
    if table_exists(t):
        with conn.cursor() as cur:
            cur.execute(f"SELECT {PK[t]} FROM public.{t}")
            ids = [r[0] for r in cur.fetchall()]
        PRE_COUNTS[t], EXISTING_IDS[t] = len(ids), set(ids)
    else:
        PRE_COUNTS[t], EXISTING_IDS[t] = 0, set()
print("existing rows:", {t: PRE_COUNTS[t] for t in TABLES})

# Existing appointment rows (id, patient, practitioner, department, scheduled_start) so
# new visits can attach to appointments that already exist in the DB, not just this run's.
EXISTING_APPTS = []
if table_exists("appointments"):
    with conn.cursor() as cur:
        cur.execute("""SELECT appointment_id, patient_id, practitioner_id, department_id, scheduled_start
                       FROM public.appointments""")
        EXISTING_APPTS = cur.fetchall()

def next_start(t):
    # Only scheme ids (PRAC-/APT-/VIS-*) drive the numbering; patients are not
    # numbered at all (their ids are FHIR subject ids), and any non-scheme ids
    # are tolerated and skipped.
    nums = [int(i.split("-")[1]) for i in EXISTING_IDS[t] if "-" in i]
    return max(nums) if nums else 0

def safe_ls(path):
    """List a volume folder, returning [] when it does not exist (yet)."""
    try:
        return dbutils.fs.ls(path)
    except Exception:
        return []

# --- Patients come from the FHIR API: every subject id in the full observations
# history (archive + landing batches, landed by the fetch notebook) that is not
# yet in RDS gets one patient, with patient_id EXACTLY equal to the subject id
# (the FHIR Bundle references subjects as Patient/<id>) so landed observations
# join patients naturally on patient_id. Demographics are synthesized locally.
batch_paths = [f.path for group_dir in (OBS_ARCHIVE_DIR, OBS_LANDING_DIR)
               for f in safe_ls(group_dir) if f.path.endswith(".json")]
history_subjects = set()
for path in batch_paths:
    bundle = json.loads(dbutils.fs.head(path, 10 * 1024 * 1024))
    for entry in bundle.get("entry", []):
        subject_ref = entry["resource"].get("subject", {}).get("reference")
        assert subject_ref and subject_ref.startswith("Patient/"), \
            f"observation without a subject reference in {path}"
        history_subjects.add(subject_ref.split("/")[-1])
new_subjects = sorted(history_subjects - EXISTING_IDS["patients"])
print(f"observations history: {len(history_subjects)} distinct subjects "
      f"across {len(batch_paths)} batch file(s); {len(new_subjects)} not yet in RDS")

def gen_subject_patients(subject_ids):
    rows = []
    for sid in subject_ids:
        first, last = random.choice(FIRST), random.choice(LAST)
        dob = datetime(random.randint(1935, 2010), random.randint(1, 12), random.randint(1, 28)).date()
        reg = rand_dt(START, NOW).replace(minute=0, second=0, microsecond=0)
        city, state, postal = random.choice(CITY)
        rows.append((
            sid, first, last, dob,
            random.choice(["M","F","M","F","O"]),
            f"555-{random.randint(200, 999)}-{random.randint(1000, 9999)}" if random.random() > 0.05 else None,
            f"patient.{sid}@example-health.org" if random.random() > 0.03 else None,
            city, state, postal, reg.date(), rand_dt(reg, NOW)))
    return rows

def gen_practitioners(start):
    rows = []
    for i in range(1, NUM_NEW_ROWS + 1):
        rows.append((
            f"PRAC-{start + i:06d}", random.choice(FIRST), random.choice(LAST), random.choice(SPECIALTY),
            random.choice(DEPTS),
            f"LIC-{random.randint(100000, 999999)}-{random.choice(SPECIALTY)[:3].upper()}",
            random.random() > 0.08, rand_dt(START, NOW)))
    return rows

def gen_appointments(patient_ids, practitioner_ids, start):
    rows = []
    for i in range(1, NUM_NEW_ROWS + 1):
        sched_start = rand_dt(START, NOW).replace(hour=random.randint(8, 16),
            minute=random.choice([0, 15, 30, 45]), second=0, microsecond=0)
        if sched_start > NOW - timedelta(hours=2):
            sched_start = NOW - timedelta(hours=random.randint(3, 72))
        sched_end = sched_start + timedelta(minutes=random.choice([15, 30, 45, 60]))
        created = sched_start - timedelta(days=random.randint(1, 30))
        rows.append((
            f"APT-{start + i:06d}", random.choice(patient_ids), random.choice(practitioner_ids),
            random.choice(DEPTS), sched_start, sched_end,
            random.choices(APPT_STATUS, weights=[15, 55, 15, 10, 5])[0],
            random.choice(BOOKING), created, rand_dt(created, NOW)))
    return rows

def gen_visits(appointments, start):
    rows = []
    for i in range(1, NUM_NEW_ROWS + 1):
        apt = random.choice(appointments)
        visit_start = apt[4] + timedelta(minutes=random.randint(0, 10))
        if visit_start > NOW:
            visit_start = NOW - timedelta(minutes=random.randint(30, 720))
        visit_end = visit_start + timedelta(minutes=random.randint(20, 120))
        rows.append((
            f"VIS-{start + i:06d}", apt[1], apt[2], apt[3],
            apt[0] if random.random() > 0.10 else None,
            visit_start, visit_end,
            random.choice(VISIT_TYPE),
            random.choices(VISIT_STATUS, weights=[80, 12, 8])[0],
            random.choice(DIAGNOSES),
            random.choices(DISPOSITION, weights=[45, 15, 15, 10, 10, 5])[0],
            rand_dt(visit_start, NOW)))
    return rows

start_prac = next_start("practitioners")
patients = gen_subject_patients(new_subjects)
practitioners = gen_practitioners(start_prac)

# Parents for new appointments: existing DB rows + this run's new rows
# (the FHIR subject-patients included — their clinical footprint grows every run).
patient_pool = sorted(EXISTING_IDS["patients"] | {r[0] for r in patients})
assert patient_pool, "no patients available — run the FHIR fetch notebook first (it lands the observations that discover subjects)"
practitioner_pool = sorted(EXISTING_IDS["practitioners"] | {r[0] for r in practitioners})
start_apt = next_start("appointments")
appointments = gen_appointments(patient_pool, practitioner_pool, start_apt)

# New visits attach to existing + new appointments (~10% walk-ins keep a NULL FK).
# Both shapes carry (id, patient, practitioner, department, scheduled_start) in fields 0-4.
appointment_pool = EXISTING_APPTS + appointments
start_vis = next_start("patient_visits")
visits = gen_visits(appointment_pool, start_vis)

NEW_SUBJECT_PATIENTS = len(patients)
assert len(practitioners) == len(appointments) == len(visits) == NUM_NEW_ROWS
print(f"generated: {NEW_SUBJECT_PATIENTS} new subject-patients "
      f"(patient_id = FHIR subject id) + {NUM_NEW_ROWS} new rows per other table")
if patients:
    print(f"  patients: {patients[0][0]} .. {patients[-1][0]} ({NEW_SUBJECT_PATIENTS} new)")
for t, rows in [("practitioners", practitioners), ("appointments", appointments), ("patient_visits", visits)]:
    print(f"  {t}: {rows[0][0]} .. {rows[-1][0]}")

# COMMAND ----------

# DBTITLE 1,Create the 4 source tables in RDS
# DDL per the document's proposed source schemas (§6.1), same as the Lakebase load
DDL = {
"patients": """
CREATE TABLE IF NOT EXISTS public.patients (
  patient_id        TEXT PRIMARY KEY,
  first_name        TEXT NOT NULL,
  last_name         TEXT NOT NULL,
  date_of_birth     DATE NOT NULL,
  gender            TEXT NOT NULL,
  phone             TEXT,
  email             TEXT,
  city              TEXT,
  state             TEXT,
  postal_code       TEXT,
  registration_date DATE NOT NULL,
  updated_at        TIMESTAMPTZ NOT NULL
)""",
"practitioners": """
CREATE TABLE IF NOT EXISTS public.practitioners (
  practitioner_id TEXT PRIMARY KEY,
  first_name      TEXT NOT NULL,
  last_name       TEXT NOT NULL,
  specialty       TEXT NOT NULL,
  department_id   TEXT NOT NULL,
  license_number  TEXT NOT NULL,
  active_flag     BOOLEAN NOT NULL,
  updated_at      TIMESTAMPTZ NOT NULL
)""",
"appointments": """
CREATE TABLE IF NOT EXISTS public.appointments (
  appointment_id      TEXT PRIMARY KEY,
  patient_id          TEXT NOT NULL REFERENCES public.patients(patient_id),
  practitioner_id     TEXT NOT NULL REFERENCES public.practitioners(practitioner_id),
  department_id       TEXT NOT NULL,
  scheduled_start    TIMESTAMPTZ NOT NULL,
  scheduled_end      TIMESTAMPTZ NOT NULL,
  appointment_status  TEXT NOT NULL,
  booking_channel     TEXT NOT NULL,
  created_at          TIMESTAMPTZ NOT NULL,
  updated_at          TIMESTAMPTZ NOT NULL
)""",
"patient_visits": """
CREATE TABLE IF NOT EXISTS public.patient_visits (
  visit_id             TEXT PRIMARY KEY,
  patient_id           TEXT NOT NULL REFERENCES public.patients(patient_id),
  practitioner_id      TEXT NOT NULL REFERENCES public.practitioners(practitioner_id),
  department_id        TEXT NOT NULL,
  appointment_id       TEXT REFERENCES public.appointments(appointment_id),
  visit_start          TIMESTAMPTZ NOT NULL,
  visit_end            TIMESTAMPTZ NOT NULL,
  visit_type           TEXT NOT NULL,
  visit_status         TEXT NOT NULL,
  diagnosis_code       TEXT NOT NULL,
  discharge_disposition TEXT,
  updated_at           TIMESTAMPTZ NOT NULL
)""",
}

with conn.cursor() as cur:
    cur.execute("""
      SELECT table_name FROM information_schema.tables
      WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
      ORDER BY table_name""")
    existing = [r[0] for r in cur.fetchall()]
    print("existing tables in public:", existing)

for name, stmt in DDL.items():
    with conn.cursor() as cur:
        cur.execute(stmt)
    print(f"{'created' if name not in existing else 'already exists'} {name}")
conn.commit()

# COMMAND ----------

# DBTITLE 1,Load 10,000 rows per table
INSERTS = {
    "patients": "INSERT INTO public.patients VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (patient_id) DO NOTHING",
    "practitioners": "INSERT INTO public.practitioners VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (practitioner_id) DO NOTHING",
    "appointments": "INSERT INTO public.appointments VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (appointment_id) DO NOTHING",
    "patient_visits": "INSERT INTO public.patient_visits VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (visit_id) DO NOTHING",
}
DATA = {"patients": patients, "practitioners": practitioners,
        "appointments": appointments, "patient_visits": visits}

# Insert in dependency order (parents first). ON CONFLICT DO NOTHING makes
# re-running the same increment idempotent instead of erroring on PK clashes.
for table in ["patients", "practitioners", "appointments", "patient_visits"]:
    rows = DATA[table]
    inserted = 0
    with conn.cursor() as cur:
        for row in rows:
            cur.execute(INSERTS[table], row)
            inserted += cur.rowcount
    conn.commit()
    print(f"{table}: inserted {inserted} new rows "
          f"({len(rows) - inserted} already existed and were skipped)")

# COMMAND ----------

# DBTITLE 1,Verify data in RDS
with conn.cursor() as cur:
    for t in ["patients", "practitioners", "appointments", "patient_visits"]:
        cur.execute(f"SELECT COUNT(*), COUNT(DISTINCT {PK[t]}) FROM public.{t}")
        total, distinct = cur.fetchone()
        assert total == distinct, f"{t}: duplicate PKs ({total} rows vs {distinct} distinct)"
        added = NEW_SUBJECT_PATIENTS if t == "patients" else NUM_NEW_ROWS
        expected = PRE_COUNTS[t] + added
        assert total == expected, f"{t}: expected {PRE_COUNTS[t]} + {added} = {expected} rows, got {total}"
        print(f"{t}: {PRE_COUNTS[t]} -> {total} rows (+{added}), PKs unique")

    cur.execute("""SELECT COUNT(*) FROM public.appointments a
                   LEFT JOIN public.patients p ON p.patient_id = a.patient_id
                   LEFT JOIN public.practitioners pr ON pr.practitioner_id = a.practitioner_id
                   WHERE p.patient_id IS NULL OR pr.practitioner_id IS NULL""")
    orphan_appts = cur.fetchone()[0]
    cur.execute("""SELECT COUNT(*) FROM public.patient_visits v
                   LEFT JOIN public.patients p ON p.patient_id = v.patient_id
                   LEFT JOIN public.practitioners pr ON pr.practitioner_id = v.practitioner_id
                   LEFT JOIN public.appointments a ON a.appointment_id = v.appointment_id
                   WHERE p.patient_id IS NULL OR pr.practitioner_id IS NULL
                      OR (v.appointment_id IS NOT NULL AND a.appointment_id IS NULL)""")
    orphan_visits = cur.fetchone()[0]
    assert orphan_appts == 0 and orphan_visits == 0, \
        f"orphan appointments={orphan_appts}, orphan visits={orphan_visits}"
    print(f"orphan appointments: {orphan_appts} | orphan visits: {orphan_visits}")

print("\nIncrement loaded and verified in AWS RDS: PKs unique, no orphan FKs.")