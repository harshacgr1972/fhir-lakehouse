# FHIR R4 lakehouse on Databricks

Python Spark notebook, Unity Catalog, Delta Lake and a serverless Lakeflow Job. Use a dedicated schema. The job replaces its Silver tables and Gold views each time. Keep raw files, credentials and patient records out of Git and screenshots. Use only the public test endpoint, never real patient data.

## 1. Put the code in GitHub

Extract the ZIP. Create an empty private GitHub repository named fhir-lakehouse without a README. In the extracted directory containing databricks.yml run these commands after replacing YOUR_USER.

    git init -b main
    git add .
    git commit -m "Build incremental FHIR lakehouse"
    git remote add origin https://github.com/YOUR_USER/fhir-lakehouse.git
    git push -u origin main

GitHub Actions runs syntax checks and four offline tests on pushes and pull requests. For subsequent changes use a feature branch and pull request. To edit in Databricks, connect GitHub under linked accounts and create a Git folder from the repository URL. Pull main before editing. Keep ingestion.py beside the notebook.

## 2. Choose the execution path

**Notebook first.** Open pipeline.py in the Git folder on serverless compute. Run the first cell to create widgets and storage. Defaults use catalog workspace and schema fhir_lab. Change catalog if necessary and rerun the cell. You need permission to create the schema, volume, tables and views. Run all with step=all and mode=api. Leave end_date blank for the previous three completed UTC days or supply an exclusive ISO date, e.g. 2026-12-15 for Dec 12–14. Run away from midnight UTC.

**If outbound HAPI access is blocked**, run the following locally with Python 3.10+ for the same exclusive date.

    python ingestion.py 2026-12-15

Upload the four folders inside staging to the raw volume preserving every level. For example, using an authenticated Databricks CLI after the first cell creates the volume, run

    databricks fs cp -r staging dbfs:/Volumes/workspace/fhir_lab/raw

Set mode=staged and end_date=2026-12-15, then run all. This path downloads outside Spark and replays the saved pages in Spark. Use API mode where possible for the assignment. Staged runs require fresh uploads for new dates.

## 3. Deploy the workflow

Install the current Databricks CLI and authenticate with your workspace URL. From the repository root run

    databricks auth login --host https://YOUR-WORKSPACE-HOST
    databricks bundle validate
    databricks bundle deploy
    databricks bundle run fhir

For custom values use Run now with different parameters in Jobs before launching, or replace the last command with

    databricks bundle run fhir --params mode=staged,end_date=2026-12-15,catalog=workspace,db=fhir_lab

The job passes one exclusive UTC end date to all tasks. Patient → Encounter → Observation → Condition → publish. A failure blocks downstream tasks. The daily 03:00 UTC schedule starts paused. Enable only after verifying connectivity, permissions and usage limits. Redeploy after merging changes. The bundle deploys a copy of your checkout. A Git push alone does not update the job.

## 4. Data model and recovery

Each resource uses two repeated _lastUpdated filters [start, end) and follows Bundle next links. Each run overlaps three days to catch late updates. For longer gaps rerun older windows explicitly.

| Object | Grain and purpose |
| --- | --- |
| raw/Kind/day/batch/page-*.json | Unmodified response bytes by source update day. manifest.json marks a completed download and stores request and save times. |
| page_log | One row per processed page, including empty pages. Join Bronze on run_id and file_path. Failed network attempts leave error files in the batch folder. |
| bronze_kind | One resource per extraction, including reruns. Payload is reserialized JSON. |
| silver_kind | One row per observed content change per id. valid_from is inclusive and valid_to exclusive. NULL end means current. |
| gold_patient, gold_encounter, gold_observation, gold_condition | Current records with extracted fields, technical lineage and source versions. |
| gold_patient_summary | One current patient with separate counts of current encounters, observations and conditions. Metadata describes the patient. |

Use lowercase resource names for kind. Child patient_id references gold_patient.id. Observation and Condition encounter_id reference gold_encounter.id. Each child is counted independently to avoid multiplying rows. Missing references are expected across short windows. These are counts within loaded data only.

Silver rebuilds from Bronze for this small assignment. It collapses equal timestamps to the highest numeric version then latest extraction and ignores consecutive identical content excluding meta.lastUpdated and meta.versionId. A repeated run adds audit rows but does not duplicate current keys. Search returns the latest matching resources, so overwritten intermediate versions and deletions cannot be recovered. Rerun failed windows before publishing. Partial Bronze appends are deduplicated during rebuild. Publication is per table, not atomic across all tables.

## 5. Verify before submission

Run python -m unittest -v locally. After a successful workflow run, use SQL in the same catalog and schema. Expect 12 resource/day groups for the initial window, including zero-result days. Check actual page counts and rows. The second query should return no rows. The notebook checks all four histories. Compare summary counts after replaying the same staged files.

```sql
USE CATALOG workspace;
USE SCHEMA fhir_lab;
SELECT kind, load_day, run_id, count(*) AS pages, sum(row_count) AS records
FROM page_log GROUP BY ALL ORDER BY kind, load_day;
SELECT id FROM silver_patient GROUP BY id HAVING count_if(is_current) <> 1;
SELECT count(*) AS patients, sum(encounters), sum(observations), sum(conditions)
FROM gold_patient_summary;
```

Keep the successful job graph and aggregate counts as evidence. The ZIP contains source only. No live run is claimed.

[HAPI R4](https://hapi.fhir.org/baseR4/swagger-ui/) · [Databricks bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/examples)
