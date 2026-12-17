# Databricks notebook source
from ingestion import KINDS, capture, days, records
from pathlib import Path
import json
import re
import uuid

for key, default in dict(catalog="workspace", db="fhir_lab", mode="api",
                         end_date="", step="all").items():
    dbutils.widgets.text(key, default)
get = dbutils.widgets.get
catalog, db, mode, step = map(get, ["catalog", "db", "mode", "step"])
assert all(re.fullmatch("[A-Za-z_][A-Za-z_0-9]*", x) for x in (catalog, db))
assert mode in ("api", "staged") and step in (*KINDS, "publish", "all")
sql = spark.sql
sql("SET TIME ZONE 'UTC'")
sql(f"USE CATALOG `{catalog}`")
sql(f"CREATE SCHEMA IF NOT EXISTS `{db}`")
sql(f"USE SCHEMA `{db}`")
sql("CREATE VOLUME IF NOT EXISTS raw")
root = Path(f"/Volumes/{catalog}/{db}/raw")
dates = days(get("end_date"))
run = uuid.uuid4().hex
sql("""CREATE TABLE IF NOT EXISTS page_log (
 run_id STRING, kind STRING, load_day STRING, file_path STRING, called_at TIMESTAMP,
 extraction_timestamp TIMESTAMP, raw_saved_at TIMESTAMP, api_url_or_params STRING,
 row_count BIGINT, logged_at TIMESTAMP) USING DELTA""")

# COMMAND ----------
def load(kind):
    table = "bronze_" + kind.lower()
    sql(f"""CREATE TABLE IF NOT EXISTS {table} (
      id STRING, updated STRING, source_version STRING, content_hash STRING, payload STRING,
      run_id STRING, load_day STRING, file_path STRING, extraction_timestamp TIMESTAMP,
      api_url_or_params STRING, bronze_saved_at TIMESTAMP) USING DELTA""")
    for day in dates:
        if mode == "api":
            folder = capture(root, kind, day)
        else:
            manifests = list((root / kind / day).glob("*/manifest.json"))
            if not manifests:
                raise FileNotFoundError(f"Missing staged {kind} {day}")
            folder = max(manifests, key=lambda p: json.loads(p.read_text())[0][1]).parent
        rows, logs = [], []
        def flush():
            if rows:
                spark.createDataFrame(rows, "id string, updated string, source_version string, content_hash string, payload string, run_id string, load_day string, file_path string, extracted string, api_url_or_params string").selectExpr(
                    "id","updated","source_version","content_hash","payload","run_id","load_day","file_path",
                    "cast(extracted as timestamp) extraction_timestamp","api_url_or_params",
                    "current_timestamp() bronze_saved_at").write.mode("append").saveAsTable(table)
                rows.clear()
        for name, called, extracted, saved, url in json.loads((folder/"manifest.json").read_text()):
            path = folder/name
            batch = list(records(path.read_bytes(), kind))
            rows.extend(r + (run, day, str(path), extracted, url) for r in batch)
            logs.append((run, kind, day, str(path), called, extracted, saved, url, len(batch)))
            if len(rows) >= 2000:
                flush()
        flush()
        spark.createDataFrame(logs, "run_id string, kind string, load_day string, file_path string, called string, extracted string, saved string, api_url_or_params string, row_count long").selectExpr(
            "run_id","kind","load_day","file_path","cast(called as timestamp) called_at",
            "cast(extracted as timestamp) extraction_timestamp","cast(saved as timestamp) raw_saved_at",
            "api_url_or_params","row_count","current_timestamp() logged_at").write.mode("append").saveAsTable("page_log")

# COMMAND ----------
def transform(kind):
    k = kind.lower()
    if sql(f"SELECT 1 FROM bronze_{k} WHERE trim(id)='' OR try_cast(updated AS timestamp) IS NULL LIMIT 1").take(1):
        raise ValueError(f"Invalid keys in bronze_{k}")
    sql(f"""CREATE OR REPLACE TABLE silver_{k} USING DELTA AS
    WITH ranked AS (
      SELECT *, cast(updated AS timestamp) AS valid_from,
        row_number() OVER (PARTITION BY id, cast(updated AS timestamp)
        ORDER BY try_cast(source_version AS bigint) DESC, extraction_timestamp DESC, run_id DESC) AS rn
      FROM bronze_{k}),
    distinct_events AS (
      SELECT *, lag(content_hash) OVER (PARTITION BY id ORDER BY valid_from) AS prior_hash
      FROM ranked WHERE rn=1),
    history AS (
      SELECT * EXCEPT (rn, prior_hash), lead(valid_from) OVER (PARTITION BY id ORDER BY valid_from) AS valid_to
      FROM distinct_events WHERE prior_hash IS NULL OR content_hash <> prior_hash)
    SELECT *, valid_to IS NULL AS is_current, current_timestamp() AS silver_saved_at
    FROM history""")
    fields = {
        "patient": "get_json_object(payload,'$.gender') gender, get_json_object(payload,'$.birthDate') birth_date",
        "encounter": "get_json_object(payload,'$.class.code') encounter_class, get_json_object(payload,'$.period.start') start_time",
        "observation": "get_json_object(payload,'$.valueQuantity.value') result_value, get_json_object(payload,'$.valueQuantity.unit') unit",
        "condition": "get_json_object(payload,'$.clinicalStatus.coding[0].code') clinical_status, get_json_object(payload,'$.onsetDateTime') onset_time"
    }
    def ref(path, target):
        return f"nullif(regexp_extract(get_json_object(payload,'$.{path}.reference'), '(^|/){target}/([^/]+)(/_history/[^/]+)?$', 2),'')"
    patient = "id" if k=="patient" else ref("subject","Patient")
    encounter = "id" if k=="encounter" else ref("encounter","Encounter")
    sql(f"""CREATE OR REPLACE VIEW gold_{k} AS SELECT id, {patient} patient_id,
      {encounter} encounter_id, {fields[k]}, get_json_object(payload,'$.code.coding[0].code') code,
      get_json_object(payload,'$.status') status, source_version, valid_from, valid_to, is_current,
      run_id, extraction_timestamp, api_url_or_params, bronze_saved_at, silver_saved_at
      FROM silver_{k} WHERE is_current""")
    assert not sql(f"""SELECT id FROM silver_{k} GROUP BY id
        HAVING count_if(is_current) <> 1 OR count_if(valid_to <= valid_from)>0""").take(1)

# COMMAND ----------
for resource in KINDS:
    if step in (resource, "all"):
        load(resource)
if step in ("publish", "all"):
    for resource in KINDS:
        transform(resource)
    sql("""CREATE OR REPLACE VIEW gold_patient_summary AS
      SELECT p.*, coalesce(e.n,0) encounters, coalesce(o.n,0) observations, coalesce(c.n,0) conditions
      FROM gold_patient p
      LEFT JOIN (SELECT patient_id,count(*) n FROM gold_encounter GROUP BY patient_id) e USING(patient_id)
      LEFT JOIN (SELECT patient_id,count(*) n FROM gold_observation GROUP BY patient_id) o USING(patient_id)
      LEFT JOIN (SELECT patient_id,count(*) n FROM gold_condition GROUP BY patient_id) c USING(patient_id)""")
    display(sql("SELECT kind, load_day, count(*) pages, sum(row_count) resources FROM page_log GROUP BY ALL ORDER BY 1,2"))
