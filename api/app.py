"""
FraudOut Flask API
Serves the web dashboard and handles CSV uploads + fraud detection.
"""

from flask import Flask, request, jsonify, send_from_directory
from fraud_engine import process_csv, generate_sample_data, compute_analytics
import ml_model
import hdfs_storage
import os
import json
import uuid
import random
from datetime import datetime, timezone

app = Flask(__name__, static_folder="../frontend", static_url_path="")
app.config['MAX_CONTENT_LENGTH'] = 200 * 1024 * 1024  # 200MB for large datasets like Kaggle

# In-memory job store (could be replaced with DB/HDFS later)
jobs = {}

# Store latest CSV content for training
_latest_csv_content = {"data": None}

# OTP store: { identity: { otp, created_at, attempts } }
_otp_store = {}

# Default user for demo (maps to login identity)
_DEFAULT_USER = "demo_user"


# ── Serve frontend ──
@app.route("/")
def login_page():
    return send_from_directory(app.static_folder, "login.html")

@app.route("/dashboard")
def dashboard_page():
    return send_from_directory(app.static_folder, "index.html")

@app.route("/css/<path:filename>")
def serve_css(filename):
    return send_from_directory(os.path.join(app.static_folder, "css"), filename)

@app.route("/js/<path:filename>")
def serve_js(filename):
    return send_from_directory(os.path.join(app.static_folder, "js"), filename)


# ── Auth Routes ──

@app.route("/api/send-otp", methods=["POST"])
def send_otp():
    """Generate and 'send' a 6-digit OTP. In demo mode, returns the OTP in response."""
    data = request.get_json()
    if not data or not data.get("identity"):
        return jsonify({"error": "Email or phone number required"}), 400

    identity = data["identity"].strip()
    otp_type = data.get("type", "email")

    # Generate 6-digit OTP
    otp = str(random.randint(100000, 999999))

    # Store it
    _otp_store[identity] = {
        "otp": otp,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "attempts": 0,
        "type": otp_type,
    }

    print(f"[AUTH] OTP {otp} sent to {otp_type}: {identity}")

    return jsonify({
        "message": f"OTP sent to {identity}",
        "otp": otp,  # DEMO ONLY — remove in production
    })


@app.route("/api/verify-otp", methods=["POST"])
def verify_otp():
    """Verify an OTP and return a session token."""
    data = request.get_json()
    if not data or not data.get("otp"):
        return jsonify({"error": "OTP is required"}), 400

    submitted_otp = data["otp"].strip()

    for identity, record in list(_otp_store.items()):
        record["attempts"] += 1

        if record["attempts"] > 5:
            del _otp_store[identity]
            return jsonify({"error": "Too many attempts. Please request a new OTP."}), 429

        if record["otp"] == submitted_otp:
            del _otp_store[identity]
            token = str(uuid.uuid4())
            print(f"[AUTH] ✅ Login successful: {identity}")
            return jsonify({
                "success": True,
                "token": token,
                "user": identity,
                "message": "Login successful",
            })

    return jsonify({"error": "Invalid OTP. Please try again.", "success": False}), 401


def _get_user_id():
    """Get user identity from request header (set by frontend after login)."""
    return request.headers.get("X-User-Id", _DEFAULT_USER)


# ── File Upload + HDFS Storage ──

@app.route("/api/upload", methods=["POST"])
def upload_csv():
    """Accept a CSV file upload, store in HDFS, run fraud detection, store results."""
    if "file" not in request.files:
        return jsonify({"error": "No file uploaded"}), 400

    file = request.files["file"]
    if not file.filename:
        return jsonify({"error": "Empty filename"}), 400

    if not file.filename.lower().endswith(".csv"):
        return jsonify({"error": "Only CSV files are supported"}), 400

    try:
        content = file.read().decode("utf-8")
        user_id = _get_user_id()

        # Store CSV for later training
        _latest_csv_content["data"] = content

        # Store in HDFS warehouse
        hdfs_meta = hdfs_storage.store_file(user_id, file.filename, content)

        # Run fraud detection
        results = process_csv(content)

        job_id = hdfs_meta["file_id"]  # Use HDFS file_id as job_id
        job = {
            "job_id": job_id,
            "filename": file.filename,
            "uploaded_at": hdfs_meta["uploaded_at"],
            "transaction_count": len(results["transactions"]),
            "hdfs_path": hdfs_meta["hdfs_path"],
            "file_size": hdfs_meta["size_display"],
            "results": results,
        }
        jobs[job_id] = job

        # Also save results to output directory
        output_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "output")
        os.makedirs(output_dir, exist_ok=True)
        with open(os.path.join(output_dir, f"job_{job_id}.json"), "w") as f:
            json.dump(job, f, indent=2, default=str)

        return jsonify({
            "job_id": job_id,
            "message": f"Processed {len(results['transactions'])} transactions",
            "fraud_count": results["analytics"]["summary"]["fraud_count"],
            "fraud_rate": results["analytics"]["summary"]["fraud_rate"],
            "hdfs_path": hdfs_meta["hdfs_path"],
            "file_size": hdfs_meta["size_display"],
        })

    except Exception as e:
        return jsonify({"error": f"Failed to process file: {str(e)}"}), 500


@app.route("/api/sample", methods=["POST"])
def create_sample():
    """Generate sample transaction data for demo."""
    count = request.json.get("count", 200) if request.is_json else 200
    count = min(max(count, 10), 2000)

    results = generate_sample_data(count)
    job_id = f"sample-{str(uuid.uuid4())[:6]}"
    job = {
        "job_id": job_id,
        "filename": f"sample_{count}_transactions",
        "uploaded_at": datetime.now(timezone.utc).isoformat(),
        "transaction_count": count,
        "results": results,
    }
    jobs[job_id] = job

    return jsonify({
        "job_id": job_id,
        "message": f"Generated {count} sample transactions",
        "fraud_count": results["analytics"]["summary"]["fraud_count"],
        "fraud_rate": results["analytics"]["summary"]["fraud_rate"],
    })


@app.route("/api/results/<job_id>", methods=["GET"])
def get_results(job_id):
    """Return full results for a job."""
    # Check in-memory first
    if job_id in jobs:
        return jsonify(jobs[job_id]["results"])

    # Check if we can re-process from HDFS
    user_id = _get_user_id()
    content = hdfs_storage.get_file_content(user_id, job_id)
    if content:
        results = process_csv(content)
        jobs[job_id] = {
            "job_id": job_id,
            "filename": hdfs_storage.get_file_meta(user_id, job_id).get("filename", "unknown"),
            "uploaded_at": hdfs_storage.get_file_meta(user_id, job_id).get("uploaded_at", ""),
            "transaction_count": len(results["transactions"]),
            "results": results,
        }
        return jsonify(results)

    return jsonify({"error": "Job not found"}), 404


@app.route("/api/jobs", methods=["GET"])
def list_jobs():
    """List all processed batches (in-memory + HDFS stored)."""
    user_id = _get_user_id()

    # Get files from HDFS
    hdfs_files = hdfs_storage.list_files(user_id)

    # Build job list: merge in-memory jobs with HDFS files
    seen_ids = set()
    job_list = []

    # First, add in-memory jobs
    for j in jobs.values():
        jid = j["job_id"]
        seen_ids.add(jid)
        job_list.append({
            "job_id": jid,
            "filename": j["filename"],
            "uploaded_at": j["uploaded_at"],
            "transaction_count": j.get("transaction_count", 0),
            "fraud_count": j["results"]["analytics"]["summary"]["fraud_count"],
            "fraud_rate": j["results"]["analytics"]["summary"]["fraud_rate"],
            "hdfs_path": j.get("hdfs_path", ""),
            "file_size": j.get("file_size", ""),
            "source": "memory",
        })

    # Then add HDFS files not yet in memory
    for hf in hdfs_files:
        fid = hf["file_id"]
        if fid not in seen_ids:
            job_list.append({
                "job_id": fid,
                "filename": hf["filename"],
                "uploaded_at": hf["uploaded_at"],
                "transaction_count": hf.get("row_count", 0),
                "fraud_count": 0,
                "fraud_rate": 0,
                "hdfs_path": hf.get("hdfs_path", ""),
                "file_size": hf.get("size_display", ""),
                "source": "hdfs",
            })

    return jsonify(job_list)


# ── HDFS File Management ──

@app.route("/api/files", methods=["GET"])
def list_hdfs_files():
    """List all files stored in HDFS for the current user."""
    user_id = _get_user_id()
    files = hdfs_storage.list_files(user_id)
    stats = hdfs_storage.get_storage_stats(user_id)
    return jsonify({
        "files": files,
        "stats": stats,
    })


@app.route("/api/files/<file_id>", methods=["GET"])
def get_hdfs_file(file_id):
    """Get metadata for a specific HDFS file."""
    user_id = _get_user_id()
    meta = hdfs_storage.get_file_meta(user_id, file_id)
    if not meta:
        return jsonify({"error": "File not found"}), 404
    return jsonify(meta)


@app.route("/api/files/<file_id>/analyze", methods=["POST"])
def analyze_hdfs_file(file_id):
    """Load a file from HDFS and run fraud detection on it."""
    user_id = _get_user_id()
    content = hdfs_storage.get_file_content(user_id, file_id)
    if not content:
        return jsonify({"error": "File not found in HDFS"}), 404

    meta = hdfs_storage.get_file_meta(user_id, file_id)

    # Store for training
    _latest_csv_content["data"] = content

    # Process
    results = process_csv(content)

    job = {
        "job_id": file_id,
        "filename": meta.get("filename", "unknown"),
        "uploaded_at": meta.get("uploaded_at", ""),
        "transaction_count": len(results["transactions"]),
        "hdfs_path": meta.get("hdfs_path", ""),
        "file_size": meta.get("size_display", ""),
        "results": results,
    }
    jobs[file_id] = job

    return jsonify({
        "job_id": file_id,
        "message": f"Analyzed {len(results['transactions'])} transactions from HDFS",
        "fraud_count": results["analytics"]["summary"]["fraud_count"],
        "fraud_rate": results["analytics"]["summary"]["fraud_rate"],
    })


@app.route("/api/files/<file_id>", methods=["DELETE"])
def delete_hdfs_file(file_id):
    """Delete a file from HDFS."""
    user_id = _get_user_id()
    hdfs_storage.delete_file(user_id, file_id)
    if file_id in jobs:
        del jobs[file_id]
    return jsonify({"message": "File deleted", "file_id": file_id})


# ── AI/ML Routes ──

@app.route("/api/train", methods=["POST"])
def train_model():
    """Train ML model on uploaded CSV data."""
    if "file" in request.files:
        file = request.files["file"]
        csv_content = file.read().decode("utf-8")
    elif _latest_csv_content["data"]:
        csv_content = _latest_csv_content["data"]
    else:
        return jsonify({"error": "No data available. Upload a CSV first."}), 400

    if not ml_model.is_available():
        return jsonify({"error": "scikit-learn is not installed. Run: pip install scikit-learn"}), 500

    try:
        result = ml_model.train_random_forest(csv_content)
        if "error" in result:
            return jsonify(result), 400
        return jsonify(result)
    except Exception as e:
        return jsonify({"error": f"Training failed: {str(e)}"}), 500


@app.route("/api/model-info", methods=["GET"])
def model_info():
    """Return info about the trained ML model."""
    return jsonify(ml_model.get_model_info())


if __name__ == "__main__":
    print("""
╔══════════════════════════════════════════════════════╗
║          FraudOut  —  Web Dashboard Server           ║
╠══════════════════════════════════════════════════════╣
║  Open  http://localhost:5000  in your browser        ║
║  HDFS Warehouse: hadoop/warehouse/uploads/           ║
╚══════════════════════════════════════════════════════╝
    """)
    app.run(host="0.0.0.0", port=5000, debug=True)
