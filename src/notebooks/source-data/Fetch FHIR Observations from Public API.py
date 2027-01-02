# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,Fetch FHIR Observations from Public API
# MAGIC %md
# MAGIC # Fetch FHIR Observations from Public API
# MAGIC
# MAGIC Fetch Observation resources from the public SMART Health IT FHIR R4 server's general feed (paginated, up to `MAX_PAGES` pages of 100), keep only observations whose ids are not already in the landed history, and land them as a timestamped `observations_batch_*.json` in `landing/fhirrestapi/observations/` — moving the previous batch to `archive/fhirrestapi/observations/` so landing holds exactly one batch per dataset, the same landing/archive semantics as the PostgreSQL and S3 extractions (empty increments are skipped). The full history (archive + landing, deduplicated by observation id) is the observations dataset, and its distinct subject ids are exactly what "Generate Synthetic AWS RDS Source Data" seeds as warehouse patients (patient_id == subject id) — so observations join patients naturally on patient_id.

# COMMAND ----------

# DBTITLE 1,Create Unity Catalog Volume
spark.sql("""
  CREATE VOLUME IF NOT EXISTS workspace.default.dev_healthcare_uc
""")
print("Volume ready: /Volumes/workspace/default/dev_healthcare_uc/")

# COMMAND ----------

# DBTITLE 1,Fetch and Upload FHIR Bundle
import json
from urllib.parse import urljoin
from datetime import datetime, timezone
import requests

BASE_URL = "https://r4.smarthealthit.org/Observation"
MAX_PAGES = 30  # pages of 100 observations fetched per run (30 x 100 = 3,000 max)

VOLUME_BASE = "/Volumes/workspace/default/dev_healthcare_uc"
LANDING_DIR = f"{VOLUME_BASE}/landing/fhirrestapi/observations"
ARCHIVE_DIR = f"{VOLUME_BASE}/archive/fhirrestapi/observations"

def safe_ls(path):
    """List a volume folder, returning [] when it does not exist (yet)."""
    try:
        return dbutils.fs.ls(path)
    except Exception:
        return []

# Existing landed history (archive + landing batches): observation ids already known.
history_paths = [f.path for group_dir in (ARCHIVE_DIR, LANDING_DIR)
                 for f in safe_ls(group_dir) if f.path.endswith(".json")]
known_ids = set()
for path in history_paths:
    history_bundle = json.loads(dbutils.fs.head(path, 10 * 1024 * 1024))
    known_ids.update(e["resource"]["id"] for e in history_bundle.get("entry", []))
print(f"observation history: {len(known_ids)} known ids across {len(history_paths)} batch file(s)")

# Fetch the general feed page by page, keeping only observations not already landed.
entries = []
fetched_total = 0
page_url = f"{BASE_URL}?_count=100"
for page_number in range(1, MAX_PAGES + 1):
    response = requests.get(page_url, timeout=60)
    response.raise_for_status()
    page = response.json()
    if page.get("resourceType") != "Bundle":
        raise ValueError(f"Expected a FHIR Bundle, got {page.get('resourceType')}")
    page_entries = page.get("entry", [])
    fetched_total += len(page_entries)
    for entry in page_entries:
        resource = entry["resource"]
        assert resource.get("subject", {}).get("reference"), \
            f"observation {resource.get('id')} has no subject reference"
        if resource["id"] not in known_ids:
            entries.append(entry)
            known_ids.add(resource["id"])
    next_link = next((l["url"] for l in page.get("link", []) if l.get("relation") == "next"), None)
    if not next_link:
        break
    page_url = urljoin(BASE_URL, next_link)

assert len({e["resource"]["id"] for e in entries}) == len(entries), "duplicate observation ids"
print(f"fetched {page_number} page(s) / {fetched_total} observations from the API; "
      f"{len(entries)} new ({fetched_total - len(entries)} already in history)")

if not entries:
    print("No new observations from the API — nothing to land this run.")
else:
    batch_name = f"observations_batch_{datetime.now(timezone.utc):%Y%m%d_%H%M}.json"
    bundle = {
        "resourceType": "Bundle",
        "type": "collection",
        "meta": {
            "source": BASE_URL,
            "lastUpdated": datetime.now(timezone.utc).isoformat(),
        },
        "entry": entries,
    }
    dbutils.fs.mkdirs(ARCHIVE_DIR)
    # Landing holds exactly one batch per dataset: move the previous batch to the
    # archive (mirroring landing's folder structure), then write the new batch.
    for f in safe_ls(LANDING_DIR):
        if f.path.endswith(".json"):
            dbutils.fs.mv(f.path, f"{ARCHIVE_DIR}/{f.name}")
            print(f"archived previous batch {f.name}")
    dbutils.fs.put(f"{LANDING_DIR}/{batch_name}", json.dumps(bundle, indent=2), overwrite=True)
    print(f"landed {len(entries)} new observations -> {LANDING_DIR}/{batch_name}")

# COMMAND ----------

# DBTITLE 1,Validate Uploaded JSON
import json
from decimal import Decimal
from pyspark.sql.types import DecimalType, StringType, StructField, StructType

VOLUME_BASE = "/Volumes/workspace/default/dev_healthcare_uc"
ARCHIVE_DIR = f"{VOLUME_BASE}/archive/fhirrestapi/observations"
LANDING_DIR = f"{VOLUME_BASE}/landing/fhirrestapi/observations"

def safe_ls(path):
    try:
        return dbutils.fs.ls(path)
    except Exception:
        return []

# The observations dataset is the union of every landed batch (archive + landing),
# deduplicated by observation id — consecutive API fetches overlap by design, and
# the full history is what the RDS generator scans for new patient subjects.
batch_paths = [f.path for group_dir in (ARCHIVE_DIR, LANDING_DIR)
              for f in safe_ls(group_dir) if f.path.endswith(".json")]
assert batch_paths, "no observation batches found in archive or landing"

stored_observations, seen_ids = [], set()
for path in batch_paths:
    stored_bundle = json.loads(dbutils.fs.head(path, 10 * 1024 * 1024))
    assert stored_bundle["resourceType"] == "Bundle" and stored_bundle["type"] == "collection"
    for entry in stored_bundle["entry"]:
        o = entry["resource"]
        assert o["resourceType"] == "Observation"
        assert o["status"] in {"final", "preliminary", "cancelled"}
        if o["id"] not in seen_ids:
            seen_ids.add(o["id"])
            stored_observations.append(o)

assert len(stored_observations) > 0
assert len(seen_ids) == len(stored_observations)

subjects = {o["subject"]["reference"].split("/")[-1] for o in stored_observations}
assert None not in subjects and "" not in subjects, "observation without a subject reference"

rows = []
for observation in stored_observations:
    value_numeric = observation.get("valueQuantity", {}).get("value")
    rows.append((
        observation["id"],
        observation["subject"]["reference"].split("/")[-1],
        observation.get("encounter", {}).get("reference", "").split("/")[-1] or None,
        observation.get("performer", [{}])[0].get("reference", "").split("/")[-1] or None,
        observation.get("code", {}).get("coding", [{}])[0].get("code") or observation.get("code", {}).get("text"),
        observation.get("code", {}).get("coding", [{}])[0].get("display") or observation.get("code", {}).get("text"),
        Decimal(str(value_numeric)) if value_numeric is not None else None,
        observation.get("valueString"),
        observation.get("valueQuantity", {}).get("unit"),
        observation.get("effectiveDateTime") or observation.get("effectivePeriod", {}).get("start"),
        observation["status"],
    ))

string_type = StringType()
observation_schema = StructType([
    StructField("observation_id", string_type),
    StructField("patient_id", string_type),
    StructField("visit_id", string_type),
    StructField("practitioner_id", string_type),
    StructField("observation_code", string_type),
    StructField("observation_display", string_type),
    StructField("value_numeric", DecimalType(12, 3)),
    StructField("value_text", string_type),
    StructField("unit", string_type),
    StructField("effective_at", string_type),
    StructField("status", string_type),
])
observations_df = spark.createDataFrame(rows, schema=observation_schema)
assert observations_df.count() == len(stored_observations)
assert observations_df.filter("observation_id IS NULL OR patient_id IS NULL OR effective_at IS NULL").count() == 0

print(f"Validated {len(stored_observations)} unique observations across {len(batch_paths)} "
      f"batch file(s); {len(subjects)} distinct subjects (each seeds a warehouse patient).")
display(observations_df.orderBy("observation_id"))
