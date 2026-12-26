# Databricks notebook source
# DBTITLE 1,Reset Project Data (Fresh Start)
# MAGIC %md
# MAGIC # Reset Project Data (Fresh Start)
# MAGIC
# MAGIC ONE-TIME destructive reset, run only when starting the project flow over from scratch (user-approved). Clears all three source systems and the volume so the API-driven patient flow can rebuild everything from a clean state:
# MAGIC
# MAGIC 1. **AWS RDS** — TRUNCATE the four PostgreSQL source tables (patients, practitioners, appointments, patient_visits).
# MAGIC 2. **AWS S3** — delete every object in the source bucket (old claims/payments/departments batches would otherwise be re-landed by the S3 extractor and fail FK verification against the new history).
# MAGIC 3. **Unity Catalog Volume** — clear `landing/` and `archive/` under `dev_healthcare_uc` (archive mirrors landing's folder structure, so both go).
# MAGIC
# MAGIC After this notebook, run the project chain in the new order: FHIR fetch → RDS generator → PostgreSQL extraction → S3 generator → S3 extraction.

# COMMAND ----------

# DBTITLE 1,Install psycopg
# MAGIC %pip install psycopg==3.3.10 psycopg-binary==3.3.10
# MAGIC # unquoted, pinned requirements: the serverless job environment pre-installer
# MAGIC # rejects quoted requirements like "psycopg[binary]" with ERROR_INVALID_REQUIREMENT.

# COMMAND ----------

# DBTITLE 1,Reset AWS RDS
# Step 1: truncate the four PostgreSQL source tables in AWS RDS.
import psycopg

RDS_HOST = "database-1.cf4yeiiu2q42.ap-south-1.rds.amazonaws.com"
RDS_PORT = 5432
RDS_DB = "postgres"
RDS_USER = "postgres"
RDS_PASSWORD = dbutils.secrets.get("healthcare", "rds_password")

conn = psycopg.connect(host=RDS_HOST, port=RDS_PORT, dbname=RDS_DB, user=RDS_USER,
                        password=RDS_PASSWORD, sslmode="require", connect_timeout=15)
tables = ["patients", "practitioners", "appointments", "patient_visits"]
with conn.cursor() as cur:
    cur.execute("TRUNCATE TABLE " + ", ".join(f"public.{t}" for t in tables))
conn.commit()
with conn.cursor() as cur:
    for t in ["patients", "practitioners", "appointments", "patient_visits"]:
        cur.execute(f"SELECT COUNT(*) FROM public.{t}")
        n = cur.fetchone()[0]
        assert n == 0, f"{t}: expected 0 rows after truncate, got {n}"
        print(f"{t}: 0 rows")
conn.close()
print("RDS reset complete.")

# COMMAND ----------

# DBTITLE 1,Reset AWS S3 bucket
# Step 2: delete every object in the S3 source bucket.
import boto3

BUCKET = "demo-bucket-634003055325-ap-south-1-an"
REGION = "ap-south-1"
AWS_ACCESS_KEY_ID = dbutils.secrets.get("healthcare", "aws_access_key_id")
AWS_SECRET_ACCESS_KEY = dbutils.secrets.get("healthcare", "aws_secret_access_key")  # demo keys — rotate afterwards!

s3 = boto3.client("s3", region_name=REGION,
                  aws_access_key_id=AWS_ACCESS_KEY_ID,
                  aws_secret_access_key=AWS_SECRET_ACCESS_KEY)

objs = [o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET)
        for o in page.get("Contents", [])]
deleted = 0
for i in range(0, len(objs), 1000):
    chunk = objs[i:i + 1000]
    resp = s3.delete_objects(Bucket=BUCKET,
                             Delete={"Objects": [{"Key": k} for k in chunk], "Quiet": True})
    errors = resp.get("Errors", [])
    assert not errors, f"S3 delete errors: {errors}"
    deleted += len(chunk)

resp = s3.list_objects_v2(Bucket=BUCKET)
assert not resp.get("Contents"), f"bucket still holds {len(resp['Contents'])} objects"
print(f"S3 bucket emptied: {deleted} objects deleted.")

# COMMAND ----------

# DBTITLE 1,Reset volume landing and archive
# Step 3: clear the landing and archive areas of the dev_healthcare_uc volume.
VOLUME_BASE = "/Volumes/workspace/default/dev_healthcare_uc"

for area in ["landing", "archive"]:
    for f in dbutils.fs.ls(f"{VOLUME_BASE}/{area}"):
        dbutils.fs.rm(f.path, recurse=True)
        print(f"removed {f.path}")

for area in ["landing", "archive"]:
    try:
        remaining = dbutils.fs.ls(f"{VOLUME_BASE}/{area}")
    except Exception:
        remaining = []
    assert not remaining, f"{area} still contains: {[f.path for f in remaining]}"
    print(f"{area}: empty")
print("Volume reset complete. Fresh start ready.")
print("done")
