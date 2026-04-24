"""
compute_logger.py
-----------------
Reads, appends, and writes the compute_config audit table in ADLS.

Storage layout in ADLS:
  Container : raw
  Blob path : audit/compute_config/compute_config.parquet   ← master table
              audit/compute_config/compute_config.csv        ← human-readable copy
"""

import io
import uuid
from datetime import datetime, timezone

import pandas as pd
from azure.storage.blob import BlobServiceClient

# ── ADLS paths ────────────────────────────────────────────────────────────────
AUDIT_CONTAINER = "raw"
PARQUET_BLOB    = "audit/compute_config/compute_config.parquet"
CSV_BLOB        = "audit/compute_config/compute_config.csv"

COLUMNS = [
    "run_id",
    "config_id",
    "dataset_name",
    "execution_engine",
    "effective_start_date",
    "effective_end_date",
    "status",
    "row_count",
    "created_at",
    "updated_at",
]

TIMESTAMP_COLS = ("effective_start_date", "effective_end_date", "created_at", "updated_at")


def _now() -> pd.Timestamp:
    """Current UTC time as a timezone-aware pandas Timestamp."""
    return pd.Timestamp(datetime.now(timezone.utc))


def _to_utc(series: pd.Series) -> pd.Series:
    """
    Safely convert a Series to UTC-aware datetime64[us, UTC].
    Handles three cases:
      1. Already UTC-aware            → convert units only
      2. Aware but different timezone → convert to UTC
      3. Naive (no timezone)          → localize to UTC
    """
    if series.dtype == "object" or pd.api.types.is_string_dtype(series):
        series = pd.to_datetime(series, utc=True)

    if hasattr(series.dtype, "tz") and series.dtype.tz is not None:
        return series.dt.tz_convert("UTC").astype("datetime64[us, UTC]")
    else:
        return series.dt.tz_localize("UTC").astype("datetime64[us, UTC]")


def _blob_client(service_client: BlobServiceClient, blob: str):
    return service_client.get_blob_client(container=AUDIT_CONTAINER, blob=blob)


def _read_existing(service_client: BlobServiceClient) -> pd.DataFrame:
    """
    Download the existing parquet log from ADLS.
    Returns an empty DataFrame with correct dtypes if the file does not exist yet.
    All timestamp columns are normalised to datetime64[us, UTC] on read.
    row_count is cast to Int64 (nullable integer — avoids 7.0 float representation).
    """
    try:
        data = _blob_client(service_client, PARQUET_BLOB).download_blob().readall()
        df   = pd.read_parquet(io.BytesIO(data))
        for col in TIMESTAMP_COLS:
            if col in df.columns:
                df[col] = _to_utc(df[col])
        # Ensure row_count is always a nullable integer, never float
        df["row_count"] = df["row_count"].astype("Int64")
        return df
    except Exception:
        # First run — build an empty frame with correct dtypes
        df = pd.DataFrame(columns=COLUMNS)
        for col in TIMESTAMP_COLS:
            df[col] = pd.Series(dtype="datetime64[us, UTC]")
        df["row_count"] = pd.Series(dtype="Int64")
        return df


def _write(service_client: BlobServiceClient, df: pd.DataFrame) -> None:
    """Upload the DataFrame as both Parquet and CSV to ADLS."""
    parquet_buf = io.BytesIO()
    df.to_parquet(parquet_buf, index=False, engine="pyarrow")
    parquet_buf.seek(0)
    _blob_client(service_client, PARQUET_BLOB).upload_blob(parquet_buf, overwrite=True)

    csv_buf = io.BytesIO(df.to_csv(index=False).encode("utf-8"))
    _blob_client(service_client, CSV_BLOB).upload_blob(csv_buf, overwrite=True)


def _next_config_id(df: pd.DataFrame) -> int:
    if df.empty or "config_id" not in df.columns:
        return 1
    return int(df["config_id"].max()) + 1


# ── Public API ────────────────────────────────────────────────────────────────

def start_run(
    service_client: BlobServiceClient,
    execution_engine: str,
    dataset_name: str = "all_models",
) -> str:
    """
    Append a 'running' entry to the log.
    Returns the run_id so the caller can close it later with finish_run().
    """
    now    = _now()
    run_id = str(uuid.uuid4())

    df = _read_existing(service_client)

    new_row = pd.DataFrame([{
        "run_id":               run_id,
        "config_id":            _next_config_id(df),
        "dataset_name":         dataset_name,
        "execution_engine":     execution_engine,
        "effective_start_date": now,
        "effective_end_date":   pd.NaT,
        "status":               "running",
        "row_count":            pd.NA,   # Int64-compatible null (not None/float NaN)
        "created_at":           now,
        "updated_at":           now,
    }])

    # Normalise timestamp columns in the new row before concat
    for col in TIMESTAMP_COLS:
        new_row[col] = _to_utc(new_row[col])

    # Ensure row_count dtype is Int64 in the new row
    new_row["row_count"] = new_row["row_count"].astype("Int64")

    df = pd.concat([df, new_row], ignore_index=True)

    # Re-normalise the full frame after concat
    for col in TIMESTAMP_COLS:
        df[col] = _to_utc(df[col])
    df["row_count"] = df["row_count"].astype("Int64")

    _write(service_client, df)
    print(f"   [compute_logger] Run started  — run_id={run_id}, engine={execution_engine}")
    return run_id


def finish_run(
    service_client: BlobServiceClient,
    run_id: str,
    status: str,
    row_count: int = None,
) -> None:
    """
    Update the log row for run_id with the final status and end timestamp.
    """
    now = _now()
    df  = _read_existing(service_client)

    mask = df["run_id"] == run_id
    if not mask.any():
        print(f"   [compute_logger] WARNING: run_id {run_id} not found — skipping update.")
        return

    # Assign timestamps: cast column to object first, assign, then rebuild cleanly
    df["effective_end_date"] = df["effective_end_date"].astype(object)
    df.loc[mask, "effective_end_date"] = now
    df["effective_end_date"] = _to_utc(pd.to_datetime(df["effective_end_date"], utc=True))

    df["updated_at"] = df["updated_at"].astype(object)
    df.loc[mask, "updated_at"] = now
    df["updated_at"] = _to_utc(pd.to_datetime(df["updated_at"], utc=True))

    df.loc[mask, "status"] = status

    if row_count is not None:
        df["row_count"] = df["row_count"].astype("Int64")
        df.loc[mask, "row_count"] = int(row_count)  # explicit int, never float

    _write(service_client, df)
    print(f"   [compute_logger] Run finished — run_id={run_id}, status=({status}), row_count={row_count}")