import os
import json
import requests
from dotenv import load_dotenv
from azure.identity import AzureCliCredential

load_dotenv()

FABRIC_WORKSPACE_ID = os.getenv("FABRIC_WORKSPACE_ID")
FABRIC_NOTEBOOK_ID  = os.getenv("FABRIC_NOTEBOOK_ID")

credential = AzureCliCredential()
token = credential.get_token("https://api.fabric.microsoft.com/.default").token
headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

# Test 1: Completely empty payload — no parameters, no configuration
url = (
    f"https://api.fabric.microsoft.com/v1/workspaces/{FABRIC_WORKSPACE_ID}"
    f"/items/{FABRIC_NOTEBOOK_ID}/jobs/instances?jobType=RunNotebook"
)

print("Submitting with empty payload...")
resp = requests.post(url, headers=headers, json={})
print(f"Status code: {resp.status_code}")
print(f"Response: {resp.text}")
print(f"Location: {resp.headers.get('Location')}")