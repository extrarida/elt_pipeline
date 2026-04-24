import os
import re
import time
import json
import subprocess
import requests
import yaml
from dotenv import load_dotenv
from azure.storage.blob import BlobServiceClient
from azure.identity import AzureCliCredential

from compute_logger import start_run, finish_run

# ── Load secrets ──────────────────────────────────────────────
load_dotenv()

with open("config.yml") as f:
    config = yaml.safe_load(f)

COMPUTE   = config["compute"]
LOAD_TYPE = config["load_type"]

STORAGE_ACCOUNT = os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
SAS_TOKEN       = os.getenv("AZURE_STORAGE_SAS_TOKEN")
ACCOUNT_KEY     = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")

DB_TOKEN    = os.getenv("DATABRICKS_TOKEN")
DB_HOST     = os.getenv("DATABRICKS_HOST")
DB_NOTEBOOK = os.getenv("DATABRICKS_NOTEBOOK_PATH")

FABRIC_WORKSPACE_ID       = os.getenv("FABRIC_WORKSPACE_ID")
FABRIC_NOTEBOOK_INGEST_ID = os.getenv("FABRIC_NOTEBOOK_INGEST_ID")
FABRIC_NOTEBOOK_EXPORT_ID = os.getenv("FABRIC_NOTEBOOK_EXPORT_ID")

print("=" * 60)
print(f"  ELT PIPELINE — compute={COMPUTE}, load={LOAD_TYPE}")
print("=" * 60)


def _get_blob_service_client() -> BlobServiceClient:
    account_url = f"https://{STORAGE_ACCOUNT}.blob.core.windows.net"
    return BlobServiceClient(account_url=account_url, credential=ACCOUNT_KEY)


# ════════════════════════════════════════════════════════════
# STEP 1 — Upload CSVs to ADLS
# ════════════════════════════════════════════════════════════
def upload_to_adls():
    print("\n[STEP 1] Uploading CSVs to ADLS...")
    client = _get_blob_service_client()

    for local_path, blob_name in [("data/customers.csv", "customers.csv"),
                                   ("data/orders.csv",    "orders.csv")]:
        with open(local_path, "rb") as f:
            client.get_blob_client(container="raw", blob=blob_name).upload_blob(f, overwrite=True)
        print(f"   Uploaded: {local_path} → adls://raw/{blob_name}")
    print("   [OK] Upload complete.")


# ════════════════════════════════════════════════════════════
# STEP 2a — Run Databricks notebook
# ════════════════════════════════════════════════════════════
def run_databricks_notebook(mode: str):
    print(f"\n[STEP] Running Databricks notebook (mode={mode})...")

    headers = {"Authorization": f"Bearer {DB_TOKEN}", "Content-Type": "application/json"}
    payload = {
        "run_name": f"elt_{mode}",
        "tasks": [{
            "task_key": "elt_task",
            "notebook_task": {
                "notebook_path": DB_NOTEBOOK,
                "base_parameters": {
                    "storage_account_name": STORAGE_ACCOUNT,
                    "sas_token":            SAS_TOKEN,
                    "mode":                 mode
                }
            }
        }]
    }

    resp = requests.post(f"{DB_HOST}/api/2.1/jobs/runs/submit", headers=headers, json=payload)
    if resp.status_code != 200:
        raise Exception(f"Databricks submit failed: {resp.text}")

    run_id = resp.json()["run_id"]
    print(f"   Submitted. run_id={run_id}")

    while True:
        status_resp = requests.get(f"{DB_HOST}/api/2.1/jobs/runs/get",
                                   headers=headers, params={"run_id": run_id}).json()
        state = status_resp["state"]["life_cycle_state"]
        print(f"   Status: {state}")

        if state == "TERMINATED":
            result = status_resp["state"]["result_state"]
            if result == "SUCCESS":
                print("   [OK] Databricks notebook complete.")
                return
            raise Exception(f"Databricks notebook failed: {result}")
        elif state in ["INTERNAL_ERROR", "SKIPPED"]:
            raise Exception(f"Databricks notebook error: {state}")
        time.sleep(10)


# ════════════════════════════════════════════════════════════
# STEP 2b — Run Fabric notebook
# ════════════════════════════════════════════════════════════
def run_fabric_notebook(notebook_id: str, label: str):
    print(f"\n[STEP] Running Fabric notebook ({label})...")

    credential = AzureCliCredential()
    token      = credential.get_token("https://api.fabric.microsoft.com/.default").token
    headers    = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    url = (
        f"https://api.fabric.microsoft.com/v1/workspaces/{FABRIC_WORKSPACE_ID}"
        f"/items/{notebook_id}/jobs/instances?jobType=RunNotebook"
    )

    resp = requests.post(url, headers=headers, json={})
    if resp.status_code not in [200, 202]:
        raise Exception(f"Fabric submit failed: {resp.status_code} {resp.text}")

    location = resp.headers.get("Location")
    print(f"   Submitted. Polling...")

    while True:
        poll_data = requests.get(location, headers=headers).json()
        status    = poll_data.get("status", "unknown")
        print(f"   Status: {status}")

        if status == "Completed":
            print(f"   [OK] Fabric notebook ({label}) complete.")
            return
        elif status in ["Failed", "Cancelled", "Deduped"]:
            print(json.dumps(poll_data, indent=2))
            raise Exception(f"Fabric notebook ({label}) failed: {status}")
        time.sleep(15)


# ════════════════════════════════════════════════════════════
# HELPERS — Row count from dbt output
# ════════════════════════════════════════════════════════════
def _row_count_from_run_results(dbt_project_dir: str):
    """
    Primary method: parse target/run_results.json.
    Works on Databricks. Returns None on Fabric (adapter doesn't populate rows_affected).
    """
    results_path = os.path.join(dbt_project_dir, "target", "run_results.json")
    try:
        with open(results_path) as f:
            run_results = json.load(f)
        total = 0
        for result in run_results.get("results", []):
            rows = result.get("adapter_response", {}).get("rows_affected", 0)
            total += rows or 0
        return total if total > 0 else None
    except Exception:
        return None


def _row_count_from_stdout(stdout: str):
    """
    Fallback method: parse dbt's terminal output.
    Looks for the summary line: 'PASS=7 WARN=0 ERROR=0 SKIP=0 NO-OP=0 TOTAL=7'
    and returns the PASS count as a proxy for models successfully written.
    Also captures individual model row counts if the adapter prints them,
    e.g. 'OK created sql table model dbo.mart_revenue_by_customer ... [OK in 2.91s]'
    """
    # Try to get total models passed from the summary line
    summary_match = re.search(r"PASS=(\d+)", stdout)
    if summary_match:
        return int(summary_match.group(1))
    return None


def _get_row_count(dbt_project_dir: str, stdout: str):
    """
    Try run_results.json first (Databricks), fall back to stdout parsing (Fabric).
    """
    count = _row_count_from_run_results(dbt_project_dir)
    if count is not None:
        return count
    return _row_count_from_stdout(stdout)


# ════════════════════════════════════════════════════════════
# STEP 3 — Run dbt + log the run to ADLS
# ════════════════════════════════════════════════════════════
def run_dbt():
    print(f"\n[STEP 3] Running dbt (target={COMPUTE})...")

    dbt_project_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "my_dbt_project")
    profiles_dir    = os.path.expanduser("~/.dbt")
    env             = os.environ.copy()
    env["DATABRICKS_TOKEN"] = DB_TOKEN or ""
    dbt_target      = "fabric" if COMPUTE == "fabric" else "dev"

    # ── Open audit log entry ──────────────────────────────────────────────────
    blob_client  = _get_blob_service_client()
    audit_run_id = start_run(
        service_client=blob_client,
        execution_engine=COMPUTE,
        dataset_name="all_models",
    )

    # ── Run dbt ───────────────────────────────────────────────────────────────
    result = subprocess.run(
        ["dbt", "run", "--target", dbt_target,
         "--project-dir", dbt_project_dir, "--profiles-dir", profiles_dir],
        capture_output=True, text=True, env=env
    )

    print(result.stdout)

    # ── Close audit log entry ─────────────────────────────────────────────────
    if result.returncode != 0:
        print(result.stderr)
        finish_run(blob_client, audit_run_id, status="failed")
        raise Exception("dbt run failed.")

    row_count = _get_row_count(dbt_project_dir, result.stdout)
    finish_run(blob_client, audit_run_id, status="success", row_count=row_count)
    print("   [OK] dbt complete.")


# ════════════════════════════════════════════════════════════
# MAIN
# ════════════════════════════════════════════════════════════
if __name__ == "__main__":
    try:
        upload_to_adls()

        if COMPUTE == "databricks":
            run_databricks_notebook(mode="ingest")
            run_dbt()
            run_databricks_notebook(mode="export")

        elif COMPUTE == "fabric":
            run_fabric_notebook(FABRIC_NOTEBOOK_INGEST_ID, "ingest")
            run_dbt()
            run_fabric_notebook(FABRIC_NOTEBOOK_EXPORT_ID, "export")

        else:
            raise Exception(f"Unknown compute: '{COMPUTE}'. Use 'databricks' or 'fabric'.")

        print("\n" + "=" * 60)
        print(f"  PIPELINE COMPLETE. compute={COMPUTE}")
        print("=" * 60)

    except Exception as e:
        print(f"\n[FAILED] {e}")
        raise