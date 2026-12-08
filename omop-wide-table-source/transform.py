#!/usr/bin/env python3
"""
OMOP Wide Table Source - Custom Node Container

Exports a wide-format ("one row per subject-visit") view of the caller's
granted OMOP cohort data and uploads it as Parquet for downstream nodes.

The heavy lifting is the vendored SDK's aggregate_to_parquet(): its
aggregate() pulls the long-format rows one cohort at a time, spools them to
temporary Parquet parts, then dedupes and pivots each local_concept.dataset off
that spool with polars' streaming engine. Peak memory is one dataset's wide
frame, not the whole pull -- which is what keeps a large cohort from OOMing in
a pod with a ~2Gi limit.

aggregate() yields one wide frame per dataset, but a node declares its outputs
statically. Rather than make the user pick one dataset per node, every granted
dataset is stacked into a single result.parquet with a `dataset` column naming
each row's source:

    dataset | Barcode | Visit | aft_score | mmse_total
    AFT     |  B001   |  V1   |    1.0    |    null
    MMSE    |  B001   |  V1   |   null    |     28

Datasets don't share field columns, so the sheet is sparse by construction: a
row is null in the columns owned by the other datasets. That is the trade for
one file and no config -- downstream narrows it with a plain
`WHERE dataset = 'AFT'`. The SDK writes each dataset to a part file and streams
the parts into the output, so those null cells are never held in memory
(stacking in memory with pl.concat needed ~3x aggregate's peak).

Authentication reuses the caller's own identity instead of storing credentials
in the node config: Argo injects API_KEY into every node pod, this node writes
it to a token file (the only credential source the SDK reads), and the server
resolves it to the user who ran the pipeline. The key does not expire mid-run
and is revoked when the execution finishes.

This node has no S3 inputs (the data comes from the data-access server via the
SDK), so it only needs the artifact bucket's credentials:
  ARTIFACT_S3_*  - artifact bucket (workflow outputs), read+write
Writes to the exact paths the platform assigns in output.files[*].path.
"""

import json
import os
import sys
import tempfile
import time

from pipeline_sdk import boto3_compat as boto3
from pipeline_sdk import env
import polars as pl
import requests
from boto3.s3.transfer import TransferConfig
from cbr_data_access import DataAccessClient
from cbr_data_access.aggregate import aggregate_to_parquet
from cbr_data_access.exceptions import AuthenticationError, DataAccessError

# Bump this on every code change so a run's logs prove which build is live.
NODE_VERSION = "2026-12-08.2-column-type"

# The "All granted cohorts" row in the node.json select. A select option can't
# carry an empty value, so "every cohort" travels as this sentinel rather than
# as a blank.
ALL_COHORTS = "__all__"

# The "Column Type" select: which local_concept column names the wide field
# columns. Description is the default, so a node saved before the option
# existed keeps exporting the labels it always did.
COLUMN_TYPES = ("source_field_description", "source_field_name")
DEFAULT_COLUMN_TYPE = "source_field_description"


def log(msg):
    print(f"[OMOP-WIDE-TABLE-SOURCE] {msg}", flush=True)


def log_error(msg):
    print(f"[OMOP-WIDE-TABLE-SOURCE ERROR] {msg}", file=sys.stderr, flush=True)


def parse_context():
    raw = env.node_context_raw()
    return json.loads(raw)


def s3_key_from_path(s3_path):
    # s3://bucket/some/key  →  some/key
    return s3_path.replace("s3://", "").split("/", 1)[1]


def parse_request_id(raw):
    """The access-request picker stores {request_id, use_case}; older configs
    (and hand-edited ones) may carry the bare id string."""
    if isinstance(raw, dict):
        return (raw.get("request_id") or "").strip() or None
    return (str(raw).strip() or None) if raw else None


def parse_cohort(raw):
    """The ALL_COHORTS sentinel, or blank, means every granted cohort.

    The select sends ALL_COHORTS when the user picks "All granted cohorts"; a
    node saved before that option existed sends nothing. Both mean the same to
    the SDK, which reads None as its every-cohort default.
    """
    if raw is None or not str(raw).strip() or str(raw).strip() == ALL_COHORTS:
        return None
    # The SDK accepts an id or a name and resolves names against the live
    # cohort_mappings registry before any heavy pull, raising ValueError with
    # the active set — no local validation to do here.
    return str(raw).strip()


def parse_column_type(raw):
    """Blank means the default; anything else must be one of COLUMN_TYPES.

    Checked here rather than left to the SDK so a bad value fails before
    authentication and the pull, with a message naming the config field.
    """
    value = str(raw).strip() if raw is not None else ""
    if not value:
        return DEFAULT_COLUMN_TYPE
    if value not in COLUMN_TYPES:
        raise ValueError(
            f"Column Type must be one of {', '.join(COLUMN_TYPES)}; got {value!r}"
        )
    return value


def build_authenticated_client(**sdk_kwargs):
    """Build a DataAccessClient from the API key Argo injects into the pod,
    instead of credentials stored in the pipeline config.

    The SDK reads bearer tokens only from a file (token_file kwarg, else the
    platform sidecar's default path) -- it has no api_key argument -- so the
    injected key is written to a private token file and handed over by path.
    """
    api_key = env.api_key()
    if not api_key:
        raise AuthenticationError("API_KEY is not set in this pod")

    token_file = os.path.join(tempfile.gettempdir(), ".cbr-token")
    fd = os.open(token_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write(api_key)

    return DataAccessClient(token_file=token_file, driver="adbc", **sdk_kwargs)


DATASET_COLUMN = "dataset"


def stacked_dataset_names(path):
    """Distinct dataset tags in the written file; reads only that one column."""
    names = pl.scan_parquet(path).select(pl.col(DATASET_COLUMN).unique()).collect()
    return sorted(names[DATASET_COLUMN].to_list())


def main():
    log(f"version {NODE_VERSION}")
    ctx = parse_context()
    config = ctx["config"]
    node = ctx["node"]
    output = ctx["output"]

    cohort = parse_cohort(config.get("cohort"))
    column_type = parse_column_type(config.get("column_type"))
    request_id = parse_request_id(config.get("access_request"))
    out_files = output["files"]

    log(f"Node: {node['name']} | Cohort: {cohort or 'all granted'} | "
        f"Request: {request_id or 'auto'} | Column type: {column_type}")

    # Optional endpoint override (pass as a pod env var if needed)
    sdk_kwargs = {}
    if os.environ.get("CBR_BASE_URL"):
        sdk_kwargs["base_url"] = os.environ["CBR_BASE_URL"]

    # Some S3-compatible endpoints (older MinIO/Ceph) reject the request
    # checksums newer botocore adds by default. Only send them when the
    # operation actually requires it. The env form is ignored by botocore
    # versions that predate the option, so it is safe across boto3 versions.
    os.environ.setdefault("AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
    os.environ.setdefault("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_required")

    s3 = boto3.client("s3")
    bucket = env.require_artifact_bucket()

    try:
        with build_authenticated_client(**sdk_kwargs) as client:
            # token_claims decodes the token as a JWT; an opaque API key can't
            # be decoded, and either way the server is what proves it is live.
            try:
                claims = client.token_claims
                who = (claims.get("preferred_username") or claims.get("email")
                       or claims.get("sub") or "unknown")
                log(f"Token loaded; subject: {who}")
            except Exception:
                log("Token loaded (opaque key; claims not decodable)")

            if request_id:
                log(f"Setting access request: {request_id}")
                client.set_access(request_id)

            first_key = s3_key_from_path(out_files[0]["path"])

            # Parquet codec. snappy is ~5-10x cheaper to encode than zstd and
            # the output stays small. Override with PARQUET_COMPRESSION
            # (e.g. "zstd", "none").
            compression = os.environ.get("PARQUET_COMPRESSION", "snappy").strip().lower()
            if compression in ("", "none"):
                compression = None
            log(f"Parquet compression: {compression or 'none'}")

            with tempfile.TemporaryDirectory() as tmp:
                local_path = os.path.join(tmp, f"{out_files[0]['name']}.parquet")

                # Phase 1: pull + pivot + stack + encode. aggregate_to_parquet
                # streams each cohort through an on-disk spool, then streams
                # every dataset's part into one file, so this stays
                # memory-bounded; progress=log surfaces its phase timing, which
                # is the only output during a pull that can run for minutes.
                # Column order (dataset, identity columns, fields A-Z) and row
                # order (dataset, Cohort, Barcode, Visit) are the SDK's.
                t0 = time.monotonic()
                # source_field picks the wide-column labels (the Column Type
                # select); the SDK falls back to the other label when the
                # chosen one is empty for a field.
                result = aggregate_to_parquet(
                    client,
                    local_path,
                    cohort,
                    source_field=column_type,
                    dataset_column=DATASET_COLUMN,
                    compression=compression or "uncompressed",
                    progress=log,
                )
                datasets = stacked_dataset_names(local_path)
                size_mb = os.path.getsize(local_path) / 1e6
                log(f"Parquet written: {len(datasets)} dataset(s) {datasets} stacked into "
                    f"{result.rows:,} rows x {result.columns:,} cols, {size_mb:.1f} MB on disk "
                    f"(pull+pivot+encode total {time.monotonic() - t0:.1f}s); uploading next")

                # Phase 2: upload the seekable file.
                # Prefers the platform's presigned PUT URL when attached to this
                # output; falls back to boto3 + ARTIFACT_S3_* credentials otherwise
                # (dual mode during the STS-to-presigned migration).
                t1 = time.monotonic()
                main_presigned_url = out_files[0].get("presignedUrl")
                if main_presigned_url:
                    log(f"Uploading {size_mb:.1f} MB -> {out_files[0]['path']} via presigned URL ...")
                    with open(local_path, "rb") as fh:
                        resp = requests.put(main_presigned_url, data=fh, timeout=900)
                    resp.raise_for_status()
                else:
                    # This S3 endpoint doesn't support multipart uploads, so force a
                    # single PUT by raising the threshold above any realistic size.
                    # upload_file streams the body straight from disk, so even a large
                    # single PUT never buffers the whole table in memory.
                    transfer = TransferConfig(
                        multipart_threshold=5 * 1024 * 1024 * 1024,  # 5 GiB: never split
                        use_threads=False,
                    )
                    log(f"Uploading {size_mb:.1f} MB -> s3://{bucket}/{first_key} ...")
                    s3.upload_file(local_path, bucket, first_key, Config=transfer)
                dt = time.monotonic() - t1
                log(f"Upload done in {dt:.1f}s ({size_mb / max(dt, 1e-3):.1f} MB/s)")

                # Additional outputs share the same bytes. There's no presigned
                # equivalent of a server-side copy_object, but the encoded file is
                # still on local disk here, so a presigned extra output gets the
                # same bytes re-PUT directly (no S3 read needed); otherwise fall
                # back to the original single-request server-side copy.
                for f in out_files[1:]:
                    extra_key = s3_key_from_path(f["path"])
                    extra_presigned_url = f.get("presignedUrl")
                    if extra_presigned_url:
                        log(f"Uploading -> {f['path']} via presigned URL (extra output)...")
                        with open(local_path, "rb") as fh:
                            resp = requests.put(extra_presigned_url, data=fh, timeout=900)
                        resp.raise_for_status()
                    else:
                        log(f"Copying to s3://{bucket}/{extra_key} ...")
                        s3.copy_object(
                            Bucket=bucket,
                            CopySource={"Bucket": bucket, "Key": first_key},
                            Key=extra_key,
                        )

        log(f"Completed OK (version {NODE_VERSION})")
        print(json.dumps({
            "success": True,
            "version": NODE_VERSION,
            "nodeName": node["name"],
            "datasets": datasets,
            "cohort": cohort,
            "columnType": column_type,
            "rows": result.rows,
            "columns": result.columns,
            "outputs": [
                {"name": f["name"], "path": f["path"]}
                for f in out_files
            ],
        }))

    except DataAccessError as e:
        log_error(str(e))
        print(json.dumps({"success": False, "nodeName": node["name"], "error": str(e)}))
        sys.exit(1)
    except Exception as e:
        log_error(str(e))
        print(json.dumps({"success": False, "nodeName": node["name"], "error": str(e)}))
        sys.exit(1)


if __name__ == "__main__":
    main()
