import os
import time
import json
import subprocess
import requests
import yaml
from dotenv import load_dotenv
from azure.storage.blob import BlobServiceClient
from azure.identity import AzureCliCredential

# ── Load secrets ──────────────────────────────────────────────
load_dotenv()

with open("config.yml") as f:
    config = yaml.safe_load(f)

COMPUTE   = config["compute"]
LOAD_TYPE = config["load_type"]

# Shared
STORAGE_ACCOUNT = os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
SAS_TOKEN       = os.getenv("AZURE_STORAGE_SAS_TOKEN")
ACCOUNT_KEY     = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")

# Databricks
DB_TOKEN    = os.getenv("DATABRICKS_TOKEN")
DB_HOST     = os.getenv("DATABRICKS_HOST")
DB_NOTEBOOK = os.getenv("DATABRICKS_NOTEBOOK_PATH")

# Fabric — one notebook ID, one warehouse server
FABRIC_WORKSPACE_ID       = os.getenv("FABRIC_WORKSPACE_ID")
FABRIC_NOTEBOOK_INGEST_ID = os.getenv("FABRIC_NOTEBOOK_INGEST_ID")
FABRIC_NOTEBOOK_EXPORT_ID = os.getenv("FABRIC_NOTEBOOK_EXPORT_ID")

print("=" * 60)
print(f"  ELT PIPELINE — compute={COMPUTE}, load={LOAD_TYPE}")
print("=" * 60)


# ════════════════════════════════════════════════════════════
# STEP 1 — Upload CSVs to ADLS
# ════════════════════════════════════════════════════════════
def upload_to_adls():
    print("\n[STEP 1] Uploading CSVs to ADLS...")
    account_url = f"https://{STORAGE_ACCOUNT}.blob.core.windows.net"
    client      = BlobServiceClient(account_url=account_url, credential=ACCOUNT_KEY)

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
# STEP 2b — Run Fabric notebook (single notebook, mode param)
# ════════════════════════════════════════════════════════════
def run_fabric_notebook(notebook_id: str, label: str):
    print(f"\n[STEP] Running Fabric notebook ({label})...")

    credential = AzureCliCredential()
    token      = credential.get_token(
        "https://api.fabric.microsoft.com/.default"
    ).token
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type":  "application/json"
    }

    url = (
        f"https://api.fabric.microsoft.com/v1/workspaces/{FABRIC_WORKSPACE_ID}"
        f"/items/{notebook_id}/jobs/instances?jobType=RunNotebook"
    )

    resp = requests.post(url, headers=headers, json={})
    if resp.status_code not in [200, 202]:
        raise Exception(
            f"Fabric submit failed: {resp.status_code} {resp.text}"
        )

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
# STEP 3 — Run dbt
# ════════════════════════════════════════════════════════════
def run_dbt():
    print(f"\n[STEP 3] Running dbt (target={COMPUTE})...")

    dbt_project_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "my_dbt_project")
    profiles_dir    = os.path.expanduser("~/.dbt")
    env             = os.environ.copy()
    env["DATABRICKS_TOKEN"] = DB_TOKEN or ""
    dbt_target      = "fabric" if COMPUTE == "fabric" else "dev"

    result = subprocess.run(
        ["dbt", "run", "--target", dbt_target,
         "--project-dir", dbt_project_dir, "--profiles-dir", profiles_dir],
        capture_output=True, text=True, env=env
    )

    print(result.stdout)
    if result.returncode != 0:
        print(result.stderr)
        raise Exception("dbt run failed.")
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