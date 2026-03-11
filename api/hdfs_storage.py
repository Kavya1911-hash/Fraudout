"""
FraudOut HDFS Storage Layer

Stores uploaded CSV files in Hadoop HDFS.
Tries real HDFS first (via hadoop fs commands), falls back to local filesystem.

HDFS Layout:
    /fraudout/uploads/<user_id>/
        ├── <file_id>/data.csv
        └── ...

Local Fallback Layout:
    hadoop/warehouse/uploads/<user_id>/
        ├── manifest.json
        └── <file_id>/
            ├── meta.json
            └── data.csv
"""

import os
import json
import uuid
import shutil
import subprocess
from datetime import datetime, timezone

# ── Configuration ──
HADOOP_HOME = r"A:\hadoop-3.4.2"
HADOOP_BIN = os.path.join(HADOOP_HOME, "bin", "hadoop.cmd")
HDFS_BASE_PATH = "/fraudout/uploads"

# Local fallback root
_LOCAL_ROOT = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "hadoop", "warehouse", "uploads"
)

# Detect if real HDFS is available
_USE_REAL_HDFS = False

def _check_hdfs():
    """Check if real Hadoop HDFS is accessible."""
    global _USE_REAL_HDFS
    if not os.path.exists(HADOOP_BIN):
        print(f"[HDFS] Hadoop not found at {HADOOP_BIN}, using local storage")
        return
    try:
        result = subprocess.run(
            [HADOOP_BIN, "fs", "-test", "-d", "/"],
            capture_output=True, text=True, timeout=10,
            env={**os.environ, "HADOOP_HOME": HADOOP_HOME}
        )
        if result.returncode == 0:
            _USE_REAL_HDFS = True
            print(f"[HDFS] ✅ Connected to real HDFS (Hadoop {HADOOP_HOME})")
            # Ensure base directory exists
            _hdfs_mkdir(HDFS_BASE_PATH)
        else:
            print(f"[HDFS] HDFS not running, using local storage. Error: {result.stderr.strip()}")
    except Exception as e:
        print(f"[HDFS] Cannot reach HDFS ({e}), using local storage")

# Run check at import time
_check_hdfs()


# ── HDFS Commands ──

def _hdfs_cmd(args, timeout=30):
    """Run a hadoop fs command."""
    cmd = [HADOOP_BIN, "fs"] + args
    env = {**os.environ, "HADOOP_HOME": HADOOP_HOME}
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=env)
    return result

def _hdfs_mkdir(path):
    _hdfs_cmd(["-mkdir", "-p", path])

def _hdfs_put(local_path, hdfs_path):
    _hdfs_mkdir(os.path.dirname(hdfs_path))
    _hdfs_cmd(["-put", "-f", local_path, hdfs_path])

def _hdfs_get(hdfs_path, local_path):
    os.makedirs(os.path.dirname(local_path), exist_ok=True)
    result = _hdfs_cmd(["-get", hdfs_path, local_path])
    return result.returncode == 0

def _hdfs_rm(hdfs_path):
    _hdfs_cmd(["-rm", "-r", "-f", hdfs_path])

def _hdfs_exists(hdfs_path):
    result = _hdfs_cmd(["-test", "-e", hdfs_path])
    return result.returncode == 0


# ── Local Helpers ──

def _ensure_dir(path):
    os.makedirs(path, exist_ok=True)
    return path

def _user_dir(user_id):
    safe_user = user_id.replace("@", "_at_").replace(".", "_").replace("/", "_")
    return os.path.join(_LOCAL_ROOT, safe_user)

def _manifest_path(user_id):
    return os.path.join(_user_dir(user_id), "manifest.json")

def _load_manifest(user_id):
    path = _manifest_path(user_id)
    if os.path.exists(path):
        with open(path, "r") as f:
            return json.load(f)
    return {"user_id": user_id, "files": []}

def _save_manifest(user_id, manifest):
    _ensure_dir(_user_dir(user_id))
    with open(_manifest_path(user_id), "w") as f:
        json.dump(manifest, f, indent=2)

def _format_size(bytes_val):
    if bytes_val < 1024:
        return f"{bytes_val} B"
    elif bytes_val < 1024 * 1024:
        return f"{bytes_val / 1024:.1f} KB"
    elif bytes_val < 1024 * 1024 * 1024:
        return f"{bytes_val / (1024 * 1024):.1f} MB"
    else:
        return f"{bytes_val / (1024 * 1024 * 1024):.2f} GB"


# ── Public API ──

def store_file(user_id, filename, csv_content, file_size_bytes=0):
    """
    Store a CSV file. Uses real HDFS if available, else local filesystem.
    Returns dict with file_id, hdfs_path, and metadata.
    """
    file_id = str(uuid.uuid4())[:12]
    safe_user = user_id.replace("@", "_at_").replace(".", "_").replace("/", "_")

    # Always write locally first (as cache + fallback)
    file_dir = os.path.join(_user_dir(user_id), file_id)
    _ensure_dir(file_dir)
    csv_path = os.path.join(file_dir, "data.csv")
    with open(csv_path, "w", encoding="utf-8") as f:
        f.write(csv_content)

    # Count rows
    row_count = csv_content.count("\n")
    if csv_content and not csv_content.endswith("\n"):
        row_count += 1
    row_count = max(0, row_count - 1)

    actual_size = os.path.getsize(csv_path)
    hdfs_path = f"{HDFS_BASE_PATH}/{safe_user}/{file_id}/data.csv"
    storage_type = "local"

    # Upload to real HDFS if available
    if _USE_REAL_HDFS:
        try:
            _hdfs_put(csv_path, hdfs_path)
            storage_type = "hdfs"
            print(f"[HDFS] ✅ Uploaded to real HDFS: {hdfs_path}")
        except Exception as e:
            print(f"[HDFS] ⚠️ HDFS upload failed, kept in local: {e}")

    meta = {
        "file_id": file_id,
        "filename": filename,
        "hdfs_path": hdfs_path,
        "uploaded_at": datetime.now(timezone.utc).isoformat(),
        "size_bytes": actual_size,
        "size_display": _format_size(actual_size),
        "row_count": row_count,
        "storage": storage_type,
        "status": "stored",
    }

    with open(os.path.join(file_dir, "meta.json"), "w") as f:
        json.dump(meta, f, indent=2)

    manifest = _load_manifest(user_id)
    manifest["files"].append(meta)
    _save_manifest(user_id, manifest)

    print(f"[HDFS] Stored {filename} → {hdfs_path} ({meta['size_display']}, {row_count} rows, via {storage_type})")
    return meta


def list_files(user_id):
    """List all files for a user."""
    return _load_manifest(user_id).get("files", [])


def get_file_content(user_id, file_id):
    """Read a stored CSV file's content. Tries local cache, then HDFS."""
    file_dir = os.path.join(_user_dir(user_id), file_id)
    csv_path = os.path.join(file_dir, "data.csv")

    # Local cache
    if os.path.exists(csv_path):
        with open(csv_path, "r", encoding="utf-8") as f:
            return f.read()

    # Try real HDFS
    if _USE_REAL_HDFS:
        safe_user = user_id.replace("@", "_at_").replace(".", "_").replace("/", "_")
        hdfs_path = f"{HDFS_BASE_PATH}/{safe_user}/{file_id}/data.csv"
        _ensure_dir(file_dir)
        if _hdfs_get(hdfs_path, csv_path):
            with open(csv_path, "r", encoding="utf-8") as f:
                return f.read()

    return None


def get_file_meta(user_id, file_id):
    """Get metadata for a stored file."""
    file_dir = os.path.join(_user_dir(user_id), file_id)
    meta_path = os.path.join(file_dir, "meta.json")
    if not os.path.exists(meta_path):
        return None
    with open(meta_path, "r") as f:
        return json.load(f)


def delete_file(user_id, file_id):
    """Delete a file from both local and HDFS."""
    # Delete local
    file_dir = os.path.join(_user_dir(user_id), file_id)
    if os.path.exists(file_dir):
        shutil.rmtree(file_dir)

    # Delete from HDFS
    if _USE_REAL_HDFS:
        safe_user = user_id.replace("@", "_at_").replace(".", "_").replace("/", "_")
        hdfs_path = f"{HDFS_BASE_PATH}/{safe_user}/{file_id}"
        try:
            _hdfs_rm(hdfs_path)
        except Exception:
            pass

    manifest = _load_manifest(user_id)
    manifest["files"] = [f for f in manifest["files"] if f["file_id"] != file_id]
    _save_manifest(user_id, manifest)
    print(f"[HDFS] Deleted file {file_id} for user {user_id}")
    return True


def get_storage_stats(user_id):
    """Get storage statistics for a user."""
    files = list_files(user_id)
    total_size = sum(f.get("size_bytes", 0) for f in files)
    total_rows = sum(f.get("row_count", 0) for f in files)
    return {
        "total_files": len(files),
        "total_size_bytes": total_size,
        "total_size_display": _format_size(total_size),
        "total_rows": total_rows,
        "warehouse_path": f"{HDFS_BASE_PATH}/{user_id}/",
        "storage_backend": "HDFS" if _USE_REAL_HDFS else "Local (HDFS-compatible)",
        "hadoop_home": HADOOP_HOME if _USE_REAL_HDFS else None,
    }


def is_hdfs_available():
    """Check if real HDFS is being used."""
    return _USE_REAL_HDFS
