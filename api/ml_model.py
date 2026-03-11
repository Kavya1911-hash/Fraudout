"""
FraudOut ML Model — Scikit-learn based fraud detection
Trains Random Forest and Isolation Forest models on transaction data.
"""

import csv
import os
import json
import pickle
import numpy as np
from io import StringIO
from datetime import datetime, timezone

# Lazy-import sklearn to avoid errors if not yet installed
_sklearn_available = False
try:
    from sklearn.ensemble import RandomForestClassifier, IsolationForest
    from sklearn.model_selection import train_test_split
    from sklearn.metrics import (
        precision_score, recall_score, f1_score,
        accuracy_score, roc_auc_score, confusion_matrix
    )
    from sklearn.preprocessing import StandardScaler
    _sklearn_available = True
except ImportError:
    pass

# ── Paths ──
MODEL_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "models")
RF_MODEL_PATH = os.path.join(MODEL_DIR, "fraud_rf_model.pkl")
IF_MODEL_PATH = os.path.join(MODEL_DIR, "fraud_if_model.pkl")
SCALER_PATH = os.path.join(MODEL_DIR, "scaler.pkl")
MODEL_INFO_PATH = os.path.join(MODEL_DIR, "model_info.json")

# Features used for ML (Kaggle dataset columns)
KAGGLE_FEATURES = [f"V{i}" for i in range(1, 29)] + ["Amount", "Time"]
# Feature names for display
DISPLAY_FEATURES = [f"V{i}" for i in range(1, 29)] + ["Amount", "Time (sec)"]


def is_available():
    """Check if sklearn is available."""
    return _sklearn_available


def _ensure_dirs():
    os.makedirs(MODEL_DIR, exist_ok=True)


def train_random_forest(csv_content: str, test_size: float = 0.2) -> dict:
    """
    Train a Random Forest classifier on CSV data with a 'Class' column.
    Returns training metrics and feature importance.
    """
    if not _sklearn_available:
        return {"error": "scikit-learn is not installed. Run: pip install scikit-learn"}

    _ensure_dirs()

    # Parse CSV
    reader = csv.DictReader(StringIO(csv_content))
    rows = list(reader)

    if not rows or "Class" not in rows[0]:
        return {"error": "CSV must have a 'Class' column (0=legit, 1=fraud)"}

    # Extract features and labels
    X_data = []
    y_data = []
    skipped = 0

    for row in rows:
        try:
            features = []
            for f in KAGGLE_FEATURES:
                val = row.get(f, "0")
                features.append(float(val) if val else 0.0)
            X_data.append(features)
            y_data.append(int(float(row.get("Class", "0"))))
        except (ValueError, TypeError):
            skipped += 1
            continue

    if len(X_data) < 100:
        return {"error": f"Need at least 100 valid rows, got {len(X_data)}"}

    X = np.array(X_data, dtype=np.float64)
    y = np.array(y_data, dtype=np.int32)

    # Scale features
    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)

    # Train/test split (stratified to preserve fraud ratio)
    X_train, X_test, y_train, y_test = train_test_split(
        X_scaled, y, test_size=test_size, random_state=42, stratify=y
    )

    # Train Random Forest with balanced class weights
    rf = RandomForestClassifier(
        n_estimators=100,
        max_depth=12,
        min_samples_split=5,
        min_samples_leaf=2,
        class_weight="balanced",
        random_state=42,
        n_jobs=-1,
    )
    rf.fit(X_train, y_train)

    # Evaluate
    y_pred = rf.predict(X_test)
    y_prob = rf.predict_proba(X_test)[:, 1]

    precision = float(precision_score(y_test, y_pred, zero_division=0))
    recall = float(recall_score(y_test, y_pred, zero_division=0))
    f1 = float(f1_score(y_test, y_pred, zero_division=0))
    accuracy = float(accuracy_score(y_test, y_pred))
    roc_auc = float(roc_auc_score(y_test, y_prob))
    cm = confusion_matrix(y_test, y_pred).tolist()

    # Feature importance
    importances = rf.feature_importances_.tolist()
    feature_importance = sorted(
        [{"feature": DISPLAY_FEATURES[i], "importance": round(imp, 4)}
         for i, imp in enumerate(importances)],
        key=lambda x: x["importance"],
        reverse=True,
    )

    # Save model, scaler, and info
    with open(RF_MODEL_PATH, "wb") as f:
        pickle.dump(rf, f)
    with open(SCALER_PATH, "wb") as f:
        pickle.dump(scaler, f)

    # Model info
    info = {
        "model_type": "Random Forest",
        "n_estimators": 100,
        "max_depth": 12,
        "training_samples": len(X_train),
        "test_samples": len(X_test),
        "total_samples": len(X),
        "fraud_ratio": round(sum(y) / len(y) * 100, 3),
        "skipped_rows": skipped,
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "metrics": {
            "precision": round(precision, 4),
            "recall": round(recall, 4),
            "f1": round(f1, 4),
            "accuracy": round(accuracy, 4),
            "roc_auc": round(roc_auc, 4),
        },
        "confusion_matrix": {
            "tn": cm[0][0], "fp": cm[0][1],
            "fn": cm[1][0], "tp": cm[1][1],
        },
        "feature_importance": feature_importance[:15],
    }

    with open(MODEL_INFO_PATH, "w") as f:
        json.dump(info, f, indent=2)

    return info


def train_isolation_forest(csv_content: str) -> dict:
    """
    Train an Isolation Forest (unsupervised) — works even without labels.
    Good for anomaly detection when you don't have labeled fraud data.
    """
    if not _sklearn_available:
        return {"error": "scikit-learn is not installed"}

    _ensure_dirs()

    reader = csv.DictReader(StringIO(csv_content))
    rows = list(reader)

    # Detect feature columns
    feature_cols = [c for c in rows[0].keys() if c.startswith("V") or c in ("Amount", "Time")]
    if len(feature_cols) < 5:
        return {"error": "Not enough numeric features found for Isolation Forest"}

    X_data = []
    for row in rows:
        try:
            features = [float(row.get(f, "0") or "0") for f in feature_cols]
            X_data.append(features)
        except (ValueError, TypeError):
            continue

    X = np.array(X_data, dtype=np.float64)

    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)

    iso = IsolationForest(
        n_estimators=100,
        contamination=0.002,  # ~0.2% fraud rate (typical for credit card)
        random_state=42,
        n_jobs=-1,
    )
    iso.fit(X_scaled)

    with open(IF_MODEL_PATH, "wb") as f:
        pickle.dump(iso, f)
    with open(SCALER_PATH, "wb") as f:
        pickle.dump(scaler, f)

    info = {
        "model_type": "Isolation Forest (unsupervised)",
        "n_estimators": 100,
        "contamination": 0.002,
        "training_samples": len(X),
        "trained_at": datetime.now(timezone.utc).isoformat(),
        "feature_columns": feature_cols[:15],
    }

    # Save alongside RF info
    info_path = os.path.join(MODEL_DIR, "model_info_if.json")
    with open(info_path, "w") as f:
        json.dump(info, f, indent=2)

    return info


def predict_proba(rows: list) -> list:
    """
    Given a list of raw CSV row dicts, return fraud probabilities from the trained RF model.
    Returns list of floats (probabilities), or empty list if no model is available.
    """
    if not _sklearn_available or not os.path.exists(RF_MODEL_PATH):
        return []

    try:
        with open(RF_MODEL_PATH, "rb") as f:
            model = pickle.load(f)
        with open(SCALER_PATH, "rb") as f:
            scaler = pickle.load(f)
    except Exception:
        return []

    X_data = []
    valid_indices = []

    for i, row in enumerate(rows):
        try:
            features = []
            for feat in KAGGLE_FEATURES:
                val = row.get(feat, "0")
                features.append(float(val) if val else 0.0)
            X_data.append(features)
            valid_indices.append(i)
        except (ValueError, TypeError):
            continue

    if not X_data:
        return []

    X = np.array(X_data, dtype=np.float64)
    X_scaled = scaler.transform(X)
    probas = model.predict_proba(X_scaled)[:, 1].tolist()

    # Build full-length result (None for invalid rows)
    result = [None] * len(rows)
    for idx, prob in zip(valid_indices, probas):
        result[idx] = round(prob, 4)

    return result


def get_model_info() -> dict:
    """Return info about the currently trained model, or 'not trained' status."""
    if os.path.exists(MODEL_INFO_PATH):
        try:
            with open(MODEL_INFO_PATH, "r") as f:
                info = json.load(f)
            info["status"] = "trained"
            info["model_file"] = RF_MODEL_PATH
            return info
        except Exception:
            pass

    return {
        "status": "not_trained",
        "message": "No model trained yet. Upload a CSV with 'Class' labels and click 'Train AI Model'.",
    }


def has_trained_model() -> bool:
    """Check if a trained Random Forest model file exists."""
    return os.path.exists(RF_MODEL_PATH) and os.path.exists(SCALER_PATH)
