# Databricks notebook source
# MAGIC %md
# MAGIC # Generate Synthetic AWS Source Data and Upload to S3
# MAGIC
# MAGIC Appends new synthetic rows for the AWS/S3 source datasets (departments, claims, payments) per the "Source Datasets and File Formats" section of the *Healthcare Databricks Project Technical Overview* document, and uploads one timestamped CSV increment batch per dataset to the S3 bucket `demo-bucket-634003055325-ap-south-1-an`. The generator is increment-aware: it reads the full landed history (archive + landing in the `dev_healthcare_uc` volume), claims only visits that have never been claimed before, and continues claim/payment/department ID numbering past the current max, so batches stay referentially consistent and never collide with landed primary keys. On a fresh start (empty departments history) it seeds the base DEPT-001..DEPT-012 departments, which the PostgreSQL practitioners/appointments/visits reference. Run it after "Extract PostgreSQL Source to Landing Volume" so the new visits are available to claim; the companion "Extract AWS S3 Source to Landing Volume" notebook lands these files in `landing/aws/` of the volume.
# MAGIC
# MAGIC Note: the document's exact AWS column lists could not be read from this workspace (public DBFS root is disabled); the column schemas below follow the document's PostgreSQL §6.1 conventions. Synthetic data only.

# COMMAND ----------

# DBTITLE 1,AWS S3 configuration
# AWS S3 configuration — credentials are read from the 'healthcare' secret scope (demo keys: rotate afterwards!)
BUCKET = "demo-bucket-634003055325-ap-south-1-an"
REGION = "ap-south-1"
AWS_ACCESS_KEY_ID = dbutils.secrets.get("healthcare", "aws_access_key_id")
AWS_SECRET_ACCESS_KEY = dbutils.secrets.get("healthcare", "aws_secret_access_key")

NUM_NEW_DEPARTMENTS = 5  # new department IDs appended past the current max on each run

def have_credentials():
    return (not AWS_ACCESS_KEY_ID.startswith("<PASTE")) and (not AWS_SECRET_ACCESS_KEY.startswith("<PASTE"))

print("Bucket:", f"s3://{BUCKET} ({REGION})")
print("Credentials configured:", have_credentials())

# COMMAND ----------

# DBTITLE 1,Source schemas and foreign-key pools
import csv, io
from datetime import datetime, timedelta, timezone

# Column lists per the document's source-schema conventions (§6.1 style).
# The document's AWS section was unreadable from this workspace, so these
# schemas are inferred — adjust here if the document's exact columns become available.
DATASET_COLUMNS = {
    "departments": ["department_id", "department_name", "department_specialty", "site",
                    "city", "state", "phone", "active_flag", "established_date", "updated_at"],
    "claims": ["claim_id", "patient_id", "practitioner_id", "department_id", "visit_id",
               "service_date", "diagnosis_code", "procedure_code", "claim_amount",
               "payer_name", "claim_status", "submitted_date", "updated_at"],
    "payments": ["payment_id", "claim_id", "payment_date", "amount_paid",
                 "payment_method", "payment_status", "reference_number", "updated_at"],
}

VOLUME_BASE = "/Volumes/workspace/default/dev_healthcare_uc"

def safe_ls(path):
    """List a volume folder, returning [] when it does not exist (yet)."""
    try:
        return dbutils.fs.ls(path)
    except Exception:
        return []

def read_history(source, dataset):
    """Union of all archived + current landing batches for one dataset (its full landed history)."""
    paths = [f.path for group in ("archive", "landing")
             for f in safe_ls(f"{VOLUME_BASE}/{group}/{source}/{dataset}")
             if f.path.endswith(".csv")]
    return spark.read.csv(paths, header=True) if paths else None

# --- Landed PostgreSQL history: the real FK universe (patients + visits) ---
visits_df = read_history("postgresql", "patient_visits")
assert visits_df is not None, \
    "No landed PostgreSQL visits found — run 'Extract PostgreSQL Source to Landing Volume' first."
visits = visits_df.select("visit_id", "patient_id", "practitioner_id", "department_id",
                          "visit_start", "diagnosis_code").collect()
patients_df = read_history("postgresql", "patients")
patient_ids = {r[0] for r in patients_df.select("patient_id").collect()} if patients_df is not None else set()

# --- Landed AWS history: claimed visits, existing PKs, and current max ID numbers ---
claims_history = read_history("aws", "claims")
payments_history = read_history("aws", "payments")
departments_history = read_history("aws", "departments")

claimed_visit_ids = ({r[0] for r in claims_history.select("visit_id").collect()}
                     if claims_history is not None else set())
existing_claim_ids = ({r[0] for r in claims_history.select("claim_id").collect()}
                      if claims_history is not None else set())
existing_payment_ids = ({r[0] for r in payments_history.select("payment_id").collect()}
                        if payments_history is not None else set())
existing_department_ids = ({r[0] for r in departments_history.select("department_id").collect()}
                           if departments_history is not None else set())

def max_num(ids):
    nums = [int(i.split("-")[1]) for i in ids]
    return max(nums) if nums else 0

MAX_CLAIM = max_num(existing_claim_ids)
MAX_PAYMENT = max_num(existing_payment_ids)
MAX_DEPARTMENT = max_num(existing_department_ids)

# Only visits that have never been claimed get a claim in this increment —
# this preserves the one-claim-per-visit invariant across all batches ever landed.
unclaimed_visits = [v for v in visits if v["visit_id"] not in claimed_visit_ids]
print(f"visit history: {len(visits)} | already claimed: {len(claimed_visit_ids)} | unclaimed: {len(unclaimed_visits)}")
print(f"patient history: {len(patient_ids)}")
print(f"current max IDs -> CLM-{MAX_CLAIM:06d} | PAY-{MAX_PAYMENT:06d} | DEPT-{MAX_DEPARTMENT:03d}")
print("sample visit:", visits[0].asDict())

# COMMAND ----------

# DBTITLE 1,Generate 10,000 synthetic rows per dataset
import random

# Fresh run time and a fresh seed for each increment
NOW = datetime.now(timezone.utc)
START = NOW - timedelta(days=730)
random.seed(int(NOW.timestamp()))

SPECIALTIES = ["Cardiology", "Emergency Medicine", "Radiology", "Neurology", "Pediatrics",
               "Internal Medicine", "Oncology", "Orthopedics", "Obstetrics", "Dermatology",
               "Psychiatry", "Nephrology", "Gastroenterology", "Pulmonology", "Endocrinology"]
SITES = ["Main Campus", "North Clinic", "South Clinic", "East Wing", "West Wing", "Downtown Annex"]
CITIES = [("Fairview", "NJ"), ("Auburn", "AL"), ("Franklin", "TN"), ("Springfield", "IL"),
          ("Georgetown", "TX"), ("Riverside", "CA"), ("Milton", "GA"), ("Clinton", "MD")]
PROCEDURES = ["99213", "99214", "99215", "93000", "70450", "71046", "80053", "36415",
              "20610", "95807", "45378", "70551"]
PAYERS = ["BlueShield Plus", "AetnaOne", "UnitedHealthOne", "CignaCare", "Medicare",
          "Medicaid", "HumanaOne", "KaiserDirect", "SelfPay"]
CLAIM_STATUSES = ["approved", "paid", "pending", "denied", "partially_approved"]
PAYMENT_METHODS = ["insurance_eft", "ach", "credit_card", "check", "wire"]
PAYMENT_STATUSES = ["completed", "pending", "failed", "reversed"]

def rand_ts(lo, hi):
    return lo + timedelta(seconds=random.uniform(0, (hi - lo).total_seconds()))

def rand_phone():
    return f"555-{random.randint(100, 999)}-{random.randint(1000, 9999)}"

# --- departments: on a fresh start (empty departments history) seed the base
# DEPT-001..DEPT-012 — the RDS generator's practitioners/appointments/visits
# reference them and the S3 extraction's FK checks require them. Otherwise
# append NUM_NEW_DEPARTMENTS rows past the current max DEPT ID as before.
DEPT_BASE = 12  # must cover DEPT-001..DEPT-012 (the RDS generator's DEPTS constant)
departments = []
if existing_department_ids:
    dept_numbers = range(MAX_DEPARTMENT + 1, MAX_DEPARTMENT + NUM_NEW_DEPARTMENTS + 1)
else:
    print("departments history empty — seeding base DEPT-001..DEPT-012")
    dept_numbers = range(1, DEPT_BASE + 1)
for n in dept_numbers:
    specialty = SPECIALTIES[n % len(SPECIALTIES)]
    city, state = CITIES[n % len(CITIES)]
    departments.append({
        "department_id": f"DEPT-{str(n).zfill(3)}",
        "department_name": f"{specialty} Unit {n}",
        "department_specialty": specialty,
        "site": SITES[n % len(SITES)],
        "city": city,
        "state": state,
        "phone": rand_phone(),
        "active_flag": "True" if random.random() > 0.03 else "False",
        "established_date": (START + timedelta(days=random.uniform(0, 500))).strftime("%Y-%m-%d"),
        "updated_at": rand_ts(START, NOW).strftime("%Y-%m-%d %H:%M:%S+00:00"),
    })

# --- claims: one per UNCLAIMED visit (FK-consistent patient/practitioner/department/
# diagnosis inherited from the visit), claim IDs continuing past the current max ---
shuffled_visits = unclaimed_visits[:]
random.shuffle(shuffled_visits)
claims = []
for i, v in enumerate(shuffled_visits, start=1):
    visit_start = datetime.strptime(v["visit_start"], "%Y-%m-%d %H:%M:%S+00:00").replace(tzinfo=timezone.utc)
    submitted = min(visit_start + timedelta(days=random.uniform(1, 14)), NOW)
    updated = min(submitted + timedelta(days=random.uniform(0, 30)), NOW)
    claims.append({
        "claim_id": f"CLM-{str(MAX_CLAIM + i).zfill(6)}",
        "patient_id": v["patient_id"],
        "practitioner_id": v["practitioner_id"],
        "department_id": v["department_id"],
        "visit_id": v["visit_id"],
        "service_date": visit_start.strftime("%Y-%m-%d"),
        "diagnosis_code": v["diagnosis_code"],
        "procedure_code": random.choice(PROCEDURES),
        "claim_amount": f"{random.uniform(50, 25000):.2f}",
        "payer_name": random.choice(PAYERS),
        "claim_status": random.choices(CLAIM_STATUSES, weights=[30, 35, 15, 8, 12])[0],
        "submitted_date": submitted.strftime("%Y-%m-%d"),
        "updated_at": updated.strftime("%Y-%m-%d %H:%M:%S+00:00"),
    })

# --- payments: one per new claim, payment IDs continuing past the current max ---
payments = []
for i, claim in enumerate(claims, start=1):
    submitted = datetime.strptime(claim["submitted_date"], "%Y-%m-%d").replace(tzinfo=timezone.utc)
    status = random.choices(PAYMENT_STATUSES, weights=[70, 15, 10, 5])[0]
    frac = random.uniform(0.2, 1.0) if status in ("completed", "reversed") else random.uniform(0.0, 1.0)
    paid = round(float(claim["claim_amount"]) * frac, 2)
    payments.append({
        "payment_id": f"PAY-{str(MAX_PAYMENT + i).zfill(6)}",
        "claim_id": claim["claim_id"],
        "payment_date": min(submitted + timedelta(days=random.uniform(5, 60)), NOW).strftime("%Y-%m-%d"),
        "amount_paid": f"{paid:.2f}",
        "payment_method": random.choice(PAYMENT_METHODS),
        "payment_status": status,
        "reference_number": f"TXN-{random.randint(10**11, 10**12 - 1)}",
        "updated_at": rand_ts(START, NOW).strftime("%Y-%m-%d %H:%M:%S+00:00"),
    })

DATASETS = {"departments": departments, "claims": claims, "payments": payments}
for name, rows in DATASETS.items():
    print(f"{name}: {len(rows)} new rows")

# Serialize each non-empty dataset to an in-memory CSV batch with header;
# empty increments are skipped so no dataset uploads a duplicate or empty batch
BATCH_TS = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M")
batches = {}
for name, rows in DATASETS.items():
    if not rows:
        print(f"{name}: no new rows this run — skipping batch")
        continue
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=DATASET_COLUMNS[name], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    batches[name] = {"csv": buf.getvalue(), "s3_key": f"{name}/{name}_batch_{BATCH_TS}.csv", "rows": len(rows)}
    print(f"{name}: s3 key {batches[name]['s3_key']} ({len(batches[name]['csv'])} bytes)")
if "claims" in batches:
    print("sample claim row:", batches["claims"]["csv"].splitlines()[1])

# COMMAND ----------

# DBTITLE 1,Upload the CSV batches to S3
import boto3

assert have_credentials(), "Paste the AWS credentials in the configuration cell first."
s3 = boto3.client("s3", region_name=REGION,
                 aws_access_key_id=AWS_ACCESS_KEY_ID,
                 aws_secret_access_key=AWS_SECRET_ACCESS_KEY)

if not batches:
    print("No new rows for any dataset — nothing to upload this run.")
else:
    for name, b in batches.items():
        s3.put_object(Bucket=BUCKET, Key=b["s3_key"], Body=b["csv"].encode("utf-8"))
        print(f"uploaded s3://{BUCKET}/{b['s3_key']} ({len(b['csv'])} bytes, {b['rows']} rows)")

    # Verify the bucket now holds this run's batch files
    resp = s3.list_objects_v2(Bucket=BUCKET)
    expected_keys = {b["s3_key"] for b in batches.values()}
    found = {o["Key"]: o["Size"] for o in resp.get("Contents", []) if o["Key"] in expected_keys}
    assert len(found) == len(expected_keys), f"expected {len(expected_keys)} objects, found {found}"
    for key, size in sorted(found.items()):
        print(f"OK s3://{BUCKET}/{key} ({size} bytes)")

# COMMAND ----------

# DBTITLE 1,Verify uploaded S3 objects
# Independent verification: GET each new object back and check rows, headers, and FK
# consistency of this increment against the full landed history
for name, b in batches.items():
    body = s3.get_object(Bucket=BUCKET, Key=b["s3_key"])["Body"].read().decode("utf-8")
    lines = body.splitlines()
    assert lines[0] == ",".join(DATASET_COLUMNS[name]), f"{name}: header mismatch"
    assert len(lines) == b["rows"] + 1, f"{name}: {len(lines) - 1} data rows, expected {b['rows']}"
    print(f"OK {name}: {b['rows']} rows, header matches -> s3://{BUCKET}/{b['s3_key']}")

new_claim_ids = {c["claim_id"] for c in claims}
new_payment_ids = {p["payment_id"] for p in payments}
new_department_ids = {d["department_id"] for d in departments}
visit_id_set = {v["visit_id"] for v in visits}

# New rows must be FK-consistent and must never collide with landed history
assert all(c["visit_id"] in visit_id_set for c in claims), "claims reference unknown visits"
assert all(c["visit_id"] not in claimed_visit_ids for c in claims), "claims re-claim an already-claimed visit"
assert all(c["patient_id"] in patient_ids for c in claims), "claims reference unknown patients"
assert all(p["claim_id"] in new_claim_ids for p in payments), "payments reference unknown claims"
assert len(existing_claim_ids | new_claim_ids) == len(existing_claim_ids) + len(new_claim_ids), \
    "claim_id collides with landed history"
assert len(existing_payment_ids | new_payment_ids) == len(existing_payment_ids) + len(new_payment_ids), \
    "payment_id collides with landed history"
assert len(existing_department_ids | new_department_ids) == len(existing_department_ids) + len(new_department_ids), \
    "department_id collides with landed history"

# History + increment must still cover every department referenced by PostgreSQL data
all_department_ids = existing_department_ids | new_department_ids
assert all(f"DEPT-{str(i).zfill(3)}" in all_department_ids for i in range(1, 13)), \
    "departments history+increment does not cover DEPT-001..DEPT-012"
print("FK consistency OK: claims -> unclaimed real visits/patients, payments -> new claims, "
      "IDs continue past history, DEPT-001..DEPT-012 covered by history+increment")