# Databricks notebook source
# MAGIC %md
# MAGIC # Extract AWS S3 Source to Landing Volume
# MAGIC
# MAGIC Extracts the three AWS/S3 source datasets (departments, claims, payments) from the `demo-bucket-634003055325-ap-south-1-an` bucket (latest timestamped CSV increment batch per dataset, uploaded by the "Generate Synthetic AWS Source Data and Upload to S3" notebook) and lands them in the `dev_healthcare_uc` volume under `landing/aws/`, following the "Source Datasets and File Formats" and "Unity Catalog Volume layout" sections of the *Healthcare Databricks Project Technical Overview* document. Landing is idempotent: a batch already present in the archived + landed history is skipped, and the previous landing batch is moved to `archive/aws/<dataset>/` so each landing folder always holds exactly one batch. Downstream Auto Loader ingestion should monitor the landing dataset folders only — never the archive paths.

# COMMAND ----------

# DBTITLE 1,AWS S3 and volume configuration
# AWS S3 configuration — same credentials as the generator notebook, read from the 'healthcare' secret scope (demo keys: rotate afterwards!)
BUCKET = "demo-bucket-634003055325-ap-south-1-an"
REGION = "ap-south-1"
AWS_ACCESS_KEY_ID = dbutils.secrets.get("healthcare", "aws_access_key_id")
AWS_SECRET_ACCESS_KEY = dbutils.secrets.get("healthcare", "aws_secret_access_key")

VOLUME_BASE = "/Volumes/workspace/default/dev_healthcare_uc"
DATASETS = ["departments", "claims", "payments"]

def have_credentials():
    return (not AWS_ACCESS_KEY_ID.startswith("<PASTE")) and (not AWS_SECRET_ACCESS_KEY.startswith("<PASTE"))

print("Source:", f"s3://{BUCKET} ({REGION})")
print("Target volume:", VOLUME_BASE)
print("Credentials configured:", have_credentials())

# COMMAND ----------

# DBTITLE 1,Create landing folder structure
# Unity Catalog Volume layout: per-dataset landing folders for the aws source group,
# plus per-dataset archive folders where previous batches are preserved as history.
# Auto Loader must monitor landing only — archive is for history, never ingestion.
for ds in DATASETS:
    dbutils.fs.mkdirs(f"{VOLUME_BASE}/landing/aws/{ds}")
    dbutils.fs.mkdirs(f"{VOLUME_BASE}/archive/aws/{ds}")

for check in [f"{VOLUME_BASE}/landing/aws", f"{VOLUME_BASE}/archive/aws"]:
    print(check, "->", [p.path for p in dbutils.fs.ls(check)])

# COMMAND ----------

# DBTITLE 1,Extract latest S3 batches to landing volume
import boto3

assert have_credentials(), "Paste the AWS credentials in the configuration cell first."
s3 = boto3.client("s3", region_name=REGION,
                 aws_access_key_id=AWS_ACCESS_KEY_ID,
                 aws_secret_access_key=AWS_SECRET_ACCESS_KEY)

def safe_ls(path):
    """List a volume folder, returning [] when it does not exist (yet)."""
    try:
        return dbutils.fs.ls(path)
    except Exception:
        return []

def landed_filenames(ds):
    """Filenames of every batch ever landed (archive + landing) for a dataset."""
    return {f.name for group in ("archive", "landing")
            for f in safe_ls(f"{VOLUME_BASE}/{group}/aws/{ds}")
            if f.path.endswith(".csv")}

landed = {}
for ds in DATASETS:
    # latest timestamped batch per dataset folder
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=f"{ds}/")
    keys = [(o["Key"], o["LastModified"]) for o in resp.get("Contents", []) if o["Key"].endswith(".csv")]
    assert keys, f"no CSV batches found under s3://{BUCKET}/{ds}/"
    key, _ = max(keys, key=lambda k: k[1])
    filename = key.split("/")[-1]

    if filename in landed_filenames(ds):
        # Idempotent: this exact batch is already in the archived + landed history —
        # re-landing it would duplicate rows in landing and double-load Auto Loader.
        print(f"{ds}: latest batch {filename} already landed — skipping")
        landed[ds] = {"s3_key": key, "path": None, "rows": 0, "skipped": True}
        continue

    body = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read().decode("utf-8")
    volume_path = f"{VOLUME_BASE}/landing/aws/{ds}/{filename}"
    dbutils.fs.put(volume_path, body, overwrite=True)

    # Move the previous landing batch (if any) to the per-dataset archive folder so
    # landing holds exactly one batch per dataset; history stays joinable via archive+landing.
    # Compare on file names: dbutils.fs.ls paths carry a dbfs:/ prefix, so comparing raw
    # paths against the /Volumes/... volume_path never excludes the new batch.
    new_name = volume_path.rsplit("/", 1)[-1]
    previous = [f for f in safe_ls(f"{VOLUME_BASE}/landing/aws/{ds}")
                if f.path.endswith(".csv") and f.name != new_name]
    archive_folder = f"{VOLUME_BASE}/archive/aws/{ds}"
    dbutils.fs.mkdirs(archive_folder)
    for f in previous:
        dbutils.fs.mv(f.path, f"{archive_folder}/{f.name}")
        print(f"{ds}: archived previous batch {f.name}")

    landed[ds] = {"s3_key": key, "path": volume_path, "rows": len(body.splitlines()) - 1}
    print(f"{ds}: s3://{BUCKET}/{key} -> {volume_path} ({landed[ds]['rows']} rows)")

newly = {ds: v for ds, v in landed.items() if not v.get("skipped")}
print(f"{len(newly)} new batch(es) landed; {len(landed) - len(newly)} dataset(s) already up to date.")

# COMMAND ----------

# DBTITLE 1,Verify landed CSV files
# Independent verification: read the FULL history (archive + landing) per dataset and check
# headers, PK uniqueness across all batches ever landed, and cross-source FK integrity.
DATASET_COLUMNS = {
    "departments": ["department_id", "department_name", "department_specialty", "site",
                    "city", "state", "phone", "active_flag", "established_date", "updated_at"],
    "claims": ["claim_id", "patient_id", "practitioner_id", "department_id", "visit_id",
               "service_date", "diagnosis_code", "procedure_code", "claim_amount",
               "payer_name", "claim_status", "submitted_date", "updated_at"],
    "payments": ["payment_id", "claim_id", "payment_date", "amount_paid",
                 "payment_method", "payment_status", "reference_number", "updated_at"],
}
PK = {"departments": "department_id", "claims": "claim_id", "payments": "payment_id"}

def read_history(source, dataset):
    """Union of all archived + current landing batches for one dataset (its full landed history)."""
    paths = [f.path for group in ("archive", "landing")
             for f in safe_ls(f"{VOLUME_BASE}/{group}/{source}/{dataset}")
             if f.path.endswith(".csv")]
    assert paths, f"{dataset}: no landed CSV history found"
    return spark.read.csv(paths, header=True)

for ds in DATASETS:
    history = read_history("aws", ds)
    assert history.columns == DATASET_COLUMNS[ds], f"{ds}: header mismatch {history.columns}"
    total, distinct = history.count(), history.select(PK[ds]).distinct().count()
    assert total == distinct, f"{ds}: duplicate PKs across batches ({total} rows vs {distinct} distinct)"
    if not landed[ds].get("skipped"):
        batch_df = spark.read.csv(landed[ds]["path"], header=True)
        assert batch_df.count() == landed[ds]["rows"], f"{ds}: batch row-count mismatch"
    print(f"OK {ds}: history {total} rows, PKs unique across batches, header matches")

# Landing must hold at most one CSV per dataset so Auto Loader never double-loads rows;
# prior batches live under archive/aws/<dataset>/, which Auto Loader never monitors.
for ds in DATASETS:
    csvs = [f.path for f in safe_ls(f"{VOLUME_BASE}/landing/aws/{ds}") if f.path.endswith(".csv")]
    assert len(csvs) <= 1, f"{ds}: landing holds multiple batches: {csvs}"

# Cross-dataset referential integrity across the full history of BOTH source groups
claims_df = read_history("aws", "claims")
payments_df = read_history("aws", "payments")
departments_df = read_history("aws", "departments")
patients_df = read_history("postgresql", "patients")
practitioners_df = read_history("postgresql", "practitioners")
visits_df = read_history("postgresql", "patient_visits")

orphan_patients = claims_df.join(patients_df, "patient_id", "left_anti").count()
orphan_practitioners = claims_df.join(practitioners_df, "practitioner_id", "left_anti").count()
orphan_visits = claims_df.join(visits_df, "visit_id", "left_anti").count()
orphan_claims = payments_df.join(claims_df, "claim_id", "left_anti").count()
orphan_departments = claims_df.join(departments_df, "department_id", "left_anti").count()
orphan_prac_departments = practitioners_df.join(departments_df, "department_id", "left_anti").count()
assert (orphan_patients == 0 and orphan_practitioners == 0 and orphan_visits == 0
        and orphan_claims == 0 and orphan_departments == 0 and orphan_prac_departments == 0), \
    f"FK violations: patients={orphan_patients}, practitioners={orphan_practitioners}, visits={orphan_visits}, claims={orphan_claims}, departments={orphan_departments}, practitioner-departments={orphan_prac_departments}"

# One-claim-per-visit invariant across all batches ever landed
assert claims_df.select("visit_id").distinct().count() == claims_df.count(), \
    "some visits have more than one claim across batches"

dept_ids = {r[0] for r in departments_df.select("department_id").collect()}
assert {f"DEPT-{str(i).zfill(3)}" for i in range(1, 13)} <= dept_ids, \
    "departments history does not cover DEPT-001..DEPT-012"
print("FK consistency OK across archive+landing history of both source groups: claims -> patients/practitioners/departments/visits, payments -> claims, one claim per visit, DEPT-001..DEPT-012 covered")