"""
FraudOut Fraud Detection Engine
Processes transaction data (from CSV or JSON) and applies rule-based fraud scoring.
"""

import csv
import json
import uuid
import random
import os
import math
from datetime import datetime, timezone, timedelta
from collections import deque
from io import StringIO

# ── High-risk MCC codes ──
HIGH_RISK_MCC = {
    "4112", "4121", "4131", "4411", "4511", "4722",
    "4812", "4814", "4816", "4829",
    "5094", "5122", "5592", "5712", "5912", "5933",
    "5960", "5962", "5963", "5964", "5965", "5966", "5967", "5968", "5969",
    "5972", "5993", "5999",
    "6051", "6211", "6540",
    "7012", "7273", "7277", "7361", "7519", "7841", "7922",
    "7993", "7994", "7997",
    "9223", "9399",
}

MCC_LABELS = {
    "4112": "Passenger Railways", "4119": "Ambulance Services",
    "4121": "Taxicabs/Limousines", "4131": "Bus Lines",
    "4411": "Cruise Lines", "4457": "Boat Rentals",
    "4511": "Airlines", "4582": "Airports",
    "4722": "Travel Agencies", "4789": "Transportation Svcs",
    "4812": "Telecom Equipment", "4814": "Telecom Services",
    "4816": "Computer Networks", "4819": "Pay TV",
    "4829": "Money Transfer", "4900": "Utilities",
    "5013": "Motor Vehicle Parts", "5021": "Office Furniture",
    "5039": "Construction Materials", "5045": "Computers/Software",
    "5094": "Precious Stones/Jewelry", "5099": "Durable Goods",
    "5111": "Stationery/Office", "5122": "Drugs/Sundries",
    "5131": "Dry Goods", "5411": "Grocery/Supermarket",
    "5592": "Motor Vehicle Parts", "5712": "Furniture/Home",
    "5812": "Restaurants", "5814": "Fast Food",
    "5912": "Drug Stores", "5933": "Pawn Shops",
    "5942": "Book Stores", "5960": "DM Insurance",
    "5962": "DM Travel", "5963": "DM Catalog",
    "5964": "DM Subscription", "5965": "DM Catalog+Retail",
    "5966": "DM Outbound Telemarketing", "5967": "DM Inbound Telemarketing",
    "5968": "DM Subscription", "5969": "DM Other",
    "5970": "Art Supplies", "5972": "Art Dealers",
    "5993": "Tobacco/Vape", "5999": "Specialty Retail",
    "6011": "Cash Disbursements", "6012": "Financial Services",
    "6051": "Money Orders", "6211": "Securities Dealers",
    "6300": "Insurance", "6540": "Stored Value/Prepaid",
    "7011": "Hotels/Motels", "7012": "Timeshares",
    "7032": "Rec Camps", "7210": "Laundry/Cleaning",
    "7230": "Beauty/Barber", "7273": "Dating Services",
    "7276": "Tax Preparation", "7277": "Counseling",
    "7299": "Personal Services", "7311": "Advertising",
    "7321": "Credit Reporting", "7333": "Photography",
    "7342": "Exterminating", "7352": "Equipment Rental",
    "7361": "Employment Agencies", "7372": "Computer Programming",
    "7399": "Business Services", "7519": "Auto Rental",
    "7523": "Parking", "7531": "Auto Body Repair",
    "7841": "Video Rental", "7911": "Dance Studios",
    "7922": "Theatrical", "7929": "Entertainment",
    "7933": "Bowling", "7991": "Tourist Attractions",
    "7993": "Coin-Operated", "7994": "Video Game Arcades",
    "7995": "Gambling", "7996": "Amusement Parks",
    "7997": "Clubs", "7998": "Aquariums",
    "7999": "Recreation", "8221": "Education",
    "8241": "Correspondence Schools", "8244": "Business Schools",
    "8249": "Trade Schools", "9223": "Bail/Bond",
    "9311": "Tax Payments", "9399": "Government Svcs",
    "9402": "Postal Services",
}

COUNTRIES = [
    "US", "CA", "GB", "FR", "DE", "IT", "ES", "AU",
    "JP", "CN", "IN", "BR", "MX", "RU", "ZA", "NG",
    "EG", "TR", "SA", "AE", "KR",
]

CHANNELS = ["ECOMM", "POS", "MOTO", "ATM", "IVR", "OTHER", "INAPP"]

SAMPLE_MCC_CODES = [
    4112, 4119, 4121, 4131, 4411, 4457, 4511, 4582, 4722, 4789,
    4812, 4814, 4816, 4819, 4829, 4900, 5013, 5021, 5039, 5045,
    5094, 5099, 5111, 5122, 5131, 5411, 5592, 5712, 5812, 5814,
    5912, 5933, 5942, 5960, 5962, 5963, 5964, 5965, 5966, 5967,
    5968, 5969, 5970, 5972, 5993, 5999, 6011, 6012, 6051, 6211,
    6300, 6540, 7011, 7012, 7032, 7210, 7230, 7273, 7276, 7277,
    7299, 7311, 7321, 7333, 7342, 7352, 7361, 7372, 7399, 7519,
    7523, 7531, 7841, 7911, 7922, 7929, 7933, 7991, 7993, 7994,
    7995, 7996, 7997, 7998, 7999, 8221, 8241, 8244, 8249, 9223,
    9311, 9399, 9402,
]


def score_transaction(txn: dict, last_txn: dict = None, burst_count: int = 1) -> dict:
    """
    Apply rule-based fraud scoring to a single transaction.
    Returns the transaction dict enriched with truth_fraud and truth_score_prob.
    """
    base_prob = 0.02
    risk_factors = []

    mcc = str(txn.get("mcc", ""))
    if mcc in HIGH_RISK_MCC:
        boost = random.uniform(0.10, 0.20)
        base_prob += boost
        risk_factors.append(f"high_risk_mcc({mcc})")

    # Cross-border
    if last_txn:
        prev_country = last_txn.get("country_code", "")
        curr_country = txn.get("country_code", "")
        if prev_country and curr_country and prev_country != curr_country:
            base_prob += 0.15
            risk_factors.append("cross_border")

    # Night-time (UTC 23:00–06:00)
    try:
        tx_time = datetime.fromisoformat(txn.get("user_transaction_time", ""))
        if tx_time.hour >= 23 or tx_time.hour < 6:
            base_prob += 0.10
            risk_factors.append("night_time")
    except Exception:
        pass

    # Rapid burst
    if burst_count >= 4:
        base_prob += 0.25
        risk_factors.append(f"burst({burst_count})")

    # High amount
    try:
        amount = float(txn.get("amount", 0))
        if amount >= 5000:
            base_prob += 0.10
            risk_factors.append("high_amount")
    except (ValueError, TypeError):
        pass

    base_prob = min(base_prob, 0.95)
    is_fraud = 1 if base_prob > random.random() else 0

    txn["truth_fraud"] = is_fraud
    txn["truth_score_prob"] = round(base_prob, 4)
    txn["predicted_fraud"] = 1 if base_prob >= 0.5 else 0
    txn["decision"] = "REVIEW" if txn["predicted_fraud"] == 1 else "OK"
    txn["risk_factors"] = risk_factors

    return txn


def detect_kaggle_format(headers: list) -> bool:
    """Detect if CSV is the Kaggle Credit Card Fraud dataset (Time, V1..V28, Amount, Class)."""
    h = set(h.strip() for h in headers)
    return "Class" in h and "Amount" in h and "V1" in h and "V14" in h


def process_csv(file_content: str) -> dict:
    """
    Parse a CSV string, auto-detect format, apply fraud scoring, and return
    structured results with per-transaction data and summary analytics.

    Supports:
      - Kaggle Credit Card Fraud dataset (Time, V1-V28, Amount, Class)
      - Custom CSV (amount, mcc, country_code, payment_channel, card_id, etc.)
    """
    # Peek at headers to detect format
    first_line_end = file_content.index('\n')
    headers = file_content[:first_line_end].split(',')

    if detect_kaggle_format(headers):
        return process_kaggle_csv(file_content)
    else:
        return _process_standard_csv(file_content)


def process_kaggle_csv(file_content: str, max_rows: int = 50000) -> dict:
    """
    Process the Kaggle Credit Card Fraud dataset.
    Columns: Time, V1-V28, Amount, Class
    - Class is the ground truth (0=legit, 1=fraud)
    - Uses trained ML model if available, otherwise falls back to rule-based scoring
    - Time is seconds from first transaction → derive hour-of-day
    """
    import ml_model

    reader = csv.DictReader(StringIO(file_content))
    raw_rows = []
    count = 0
    for row in reader:
        if count >= max_rows:
            break
        raw_rows.append(row)
        count += 1

    # Try ML model predictions
    ml_probas = []
    using_ai = False
    if ml_model.has_trained_model():
        ml_probas = ml_model.predict_proba(raw_rows)
        if ml_probas and any(p is not None for p in ml_probas):
            using_ai = True

    # Key V-features for rule-based fallback
    KEY_V_FEATURES = ["V17", "V14", "V12", "V10", "V16", "V3", "V7", "V11"]

    transactions = []
    for i, row in enumerate(raw_rows):
        amount = _safe_float(row.get("Amount", 0))
        time_sec = _safe_float(row.get("Time", 0))
        truth_fraud = int(_safe_float(row.get("Class", 0)))
        hour = int((time_sec / 3600) % 24)

        v_values = {k: _safe_float(row.get(k, 0)) for k in KEY_V_FEATURES}

        # Use ML model score if available, otherwise use rule-based
        if using_ai and ml_probas[i] is not None:
            anomaly_score = ml_probas[i]
        else:
            anomaly_score = _compute_anomaly_score(v_values, amount)

        # Amount bucket
        if amount < 50:
            amount_bucket = "< $50"
        elif amount < 200:
            amount_bucket = "$50–$200"
        elif amount < 500:
            amount_bucket = "$200–$500"
        elif amount < 1000:
            amount_bucket = "$500–$1K"
        else:
            amount_bucket = "> $1K"

        # Risk factors
        risk_factors = []
        if v_values.get("V14", 0) < -5:
            risk_factors.append("V14_anomaly")
        if v_values.get("V17", 0) < -5:
            risk_factors.append("V17_anomaly")
        if v_values.get("V12", 0) < -5:
            risk_factors.append("V12_anomaly")
        if v_values.get("V10", 0) < -5:
            risk_factors.append("V10_anomaly")
        if amount > 1000:
            risk_factors.append("high_amount")
        if hour >= 23 or hour < 6:
            risk_factors.append("night_time")

        predicted_fraud = 1 if anomaly_score >= 0.5 else 0

        txn = {
            "token": str(uuid.uuid4())[:12],
            "amount": round(amount, 2),
            "truth_fraud": truth_fraud,
            "truth_score_prob": round(anomaly_score, 4),
            "predicted_fraud": predicted_fraud,
            "decision": "REVIEW" if predicted_fraud == 1 else "OK",
            "risk_factors": risk_factors,
            "hour": hour,
            "amount_bucket": amount_bucket,
            "mcc": "N/A",
            "country_code": "N/A",
            "payment_channel": "Card Present" if amount < 100 else "Card Not Present",
            "card_id": f"CARD_{hash(str(row.get('V1',''))) % 1000:04d}",
            "v14": round(v_values.get("V14", 0), 3),
            "v17": round(v_values.get("V17", 0), 3),
            "time_sec": time_sec,
        }
        transactions.append(txn)

    analytics = compute_kaggle_analytics(transactions)
    analytics["using_ai_model"] = using_ai
    return {"transactions": transactions, "analytics": analytics}


def _compute_anomaly_score(v_values: dict, amount: float) -> float:
    """
    Simple anomaly score from PCA features.
    Fraud transactions in the Kaggle dataset tend to have:
    - Large negative V14, V17, V12, V10
    - Unusual V3, V7 values
    We compute a normalized score in [0, 1].
    """
    # Weighted sum of deviations (negative values for key features = suspicious)
    weights = {"V14": -0.25, "V17": -0.20, "V12": -0.15, "V10": -0.15,
               "V16": -0.08, "V3": -0.07, "V7": 0.05, "V11": -0.05}

    raw = sum(v_values.get(k, 0) * w for k, w in weights.items())

    # Add small amount factor
    if amount > 500:
        raw += 0.3
    elif amount > 200:
        raw += 0.1

    # Sigmoid to squash into [0, 1]
    score = 1.0 / (1.0 + math.exp(-raw))
    return min(max(score, 0.01), 0.99)


def compute_kaggle_analytics(transactions: list) -> dict:
    """Compute analytics tailored for the Kaggle dataset."""
    if not transactions:
        return _empty_analytics()

    total = len(transactions)
    fraud_txns = [t for t in transactions if t.get("truth_fraud") == 1]
    legit_txns = [t for t in transactions if t.get("truth_fraud") == 0]
    fraud_count = len(fraud_txns)
    legit_count = len(legit_txns)

    amounts = [t.get("amount", 0) for t in transactions]
    fraud_amounts = [t.get("amount", 0) for t in fraud_txns]

    summary = {
        "total_transactions": total,
        "fraud_count": fraud_count,
        "legit_count": legit_count,
        "fraud_rate": round(fraud_count / total * 100, 2) if total else 0,
        "total_amount": round(sum(amounts), 2),
        "avg_amount": round(sum(amounts) / total, 2) if total else 0,
        "fraud_amount": round(sum(fraud_amounts), 2),
        "avg_fraud_amount": round(sum(fraud_amounts) / fraud_count, 2) if fraud_count else 0,
    }

    # Confusion matrix
    tp = sum(1 for t in transactions if t.get("truth_fraud") == 1 and t.get("predicted_fraud") == 1)
    fp = sum(1 for t in transactions if t.get("truth_fraud") == 0 and t.get("predicted_fraud") == 1)
    fn = sum(1 for t in transactions if t.get("truth_fraud") == 1 and t.get("predicted_fraud") == 0)
    tn = sum(1 for t in transactions if t.get("truth_fraud") == 0 and t.get("predicted_fraud") == 0)

    precision = round(tp / (tp + fp), 4) if (tp + fp) > 0 else 0
    recall = round(tp / (tp + fn), 4) if (tp + fn) > 0 else 0
    accuracy = round((tp + tn) / total, 4) if total > 0 else 0
    f1 = round(2 * tp / (2 * tp + fp + fn), 4) if (2 * tp + fp + fn) > 0 else 0

    confusion = {
        "tp": tp, "fp": fp, "fn": fn, "tn": tn,
        "precision": precision, "recall": recall,
        "accuracy": accuracy, "f1": f1,
    }

    # Fraud by amount bucket
    bucket_stats = {}
    for t in transactions:
        b = t.get("amount_bucket", "< $50")
        if b not in bucket_stats:
            bucket_stats[b] = {"total": 0, "fraud": 0}
        bucket_stats[b]["total"] += 1
        if t.get("truth_fraud") == 1:
            bucket_stats[b]["fraud"] += 1
    for v in bucket_stats.values():
        v["fraud_rate"] = round(v["fraud"] / v["total"] * 100, 1) if v["total"] else 0
    bucket_order = ["< $50", "$50–$200", "$200–$500", "$500–$1K", "> $1K"]
    fraud_by_amount = [{"bucket": b, **bucket_stats.get(b, {"total": 0, "fraud": 0, "fraud_rate": 0})} for b in bucket_order if b in bucket_stats]

    # Fraud by channel (derived)
    channel_stats = {}
    for t in transactions:
        ch = t.get("payment_channel", "Other")
        if ch not in channel_stats:
            channel_stats[ch] = {"total": 0, "fraud": 0}
        channel_stats[ch]["total"] += 1
        if t.get("truth_fraud") == 1:
            channel_stats[ch]["fraud"] += 1
    for v in channel_stats.values():
        v["fraud_rate"] = round(v["fraud"] / v["total"] * 100, 1) if v["total"] else 0
    fraud_by_channel = [{"channel": k, **v} for k, v in channel_stats.items()]

    # Score distribution
    score_buckets = {f"{i/10:.1f}-{(i+1)/10:.1f}": 0 for i in range(10)}
    for t in transactions:
        prob = t.get("truth_score_prob", 0)
        idx = min(int(prob * 10), 9)
        key = f"{idx/10:.1f}-{(idx+1)/10:.1f}"
        score_buckets[key] += 1
    score_distribution = [{"range": k, "count": v} for k, v in score_buckets.items()]

    # Risk factor counts
    risk_counts = {"V14_anomaly": 0, "V17_anomaly": 0, "V12_anomaly": 0, "V10_anomaly": 0, "high_amount": 0, "night_time": 0}
    for t in transactions:
        for rf in t.get("risk_factors", []):
            if rf in risk_counts:
                risk_counts[rf] += 1

    # Hourly distribution (from derived hour field)
    hourly = {str(h): {"total": 0, "fraud": 0} for h in range(24)}
    for t in transactions:
        hr = str(t.get("hour", 0))
        if hr in hourly:
            hourly[hr]["total"] += 1
            if t.get("truth_fraud") == 1:
                hourly[hr]["fraud"] += 1

    hourly_data = [{"hour": int(k), "total": v["total"], "fraud": v["fraud"]} for k, v in sorted(hourly.items(), key=lambda x: int(x[0]))]

    # No MCC or country data in Kaggle dataset
    fraud_by_mcc = []
    fraud_by_country = []

    return {
        "summary": summary,
        "confusion": confusion,
        "fraud_by_mcc": fraud_by_mcc,
        "fraud_by_country": fraud_by_country,
        "fraud_by_amount": fraud_by_amount,
        "fraud_by_channel": fraud_by_channel,
        "score_distribution": score_distribution,
        "risk_factors": risk_counts,
        "hourly": hourly_data,
    }


def _process_standard_csv(file_content: str) -> dict:
    """Process a standard CSV with amount, mcc, country_code, etc."""
    reader = csv.DictReader(StringIO(file_content))
    transactions = []
    recent_ts = {}
    last_txn = None

    for row in reader:
        txn = {
            "token": str(uuid.uuid4()),
            "amount": _safe_float(row.get("amount", row.get("Amount", 0))),
            "mcc": str(row.get("mcc", row.get("MCC", row.get("merchant_category", "")))),
            "country_code": row.get("country_code", row.get("Country", row.get("country", "US"))),
            "payment_channel": row.get("payment_channel", row.get("channel", row.get("Channel", "POS"))),
            "card_id": row.get("card_id", row.get("card_token", row.get("Card", f"CARD_{random.randint(1,10):04d}"))),
            "merchant_id": row.get("merchant_id", row.get("mid", f"M{random.randint(100000,999999)}")),
            "user_transaction_time": row.get("user_transaction_time", row.get("timestamp", row.get("time", datetime.now(timezone.utc).isoformat()))),
            "device_id": row.get("device_id", str(uuid.uuid4())),
            "lat": _safe_float(row.get("lat", row.get("latitude", round(random.uniform(-60, 60), 4)))),
            "lon": _safe_float(row.get("lon", row.get("longitude", round(random.uniform(-180, 180), 4)))),
        }

        card_id = txn["card_id"]
        burst_count = _track_burst(recent_ts, card_id, txn["user_transaction_time"])
        txn = score_transaction(txn, last_txn, burst_count)
        transactions.append(txn)
        last_txn = txn

    analytics = compute_analytics(transactions)
    return {"transactions": transactions, "analytics": analytics}


def generate_sample_data(count: int = 200) -> dict:
    """Generate sample transactions for demo purposes."""
    transactions = []
    recent_ts = {}
    last_txn = None
    card_pool = [f"CARD_{i:04d}" for i in range(15)]

    for _ in range(count):
        # Vary time across past 24 hours for interesting patterns
        hours_ago = random.uniform(0, 24)
        tx_time = datetime.now(timezone.utc) - timedelta(hours=hours_ago)

        txn = {
            "token": str(uuid.uuid4()),
            "amount": round(random.uniform(1.00, 9999.99), 2),
            "mcc": str(random.choice(SAMPLE_MCC_CODES)),
            "country_code": random.choice(COUNTRIES),
            "payment_channel": random.choice(CHANNELS),
            "card_id": random.choice(card_pool),
            "merchant_id": f"M{random.randint(100000, 999999)}",
            "user_transaction_time": tx_time.isoformat(),
            "device_id": str(uuid.uuid4()),
            "lat": round(random.uniform(-60, 60), 4),
            "lon": round(random.uniform(-180, 180), 4),
        }

        card_id = txn["card_id"]
        burst_count = _track_burst(recent_ts, card_id, txn["user_transaction_time"])
        txn = score_transaction(txn, last_txn, burst_count)
        transactions.append(txn)
        last_txn = txn

    analytics = compute_analytics(transactions)
    return {"transactions": transactions, "analytics": analytics}


def compute_analytics(transactions: list) -> dict:
    """Compute summary analytics from a list of scored transactions."""
    if not transactions:
        return _empty_analytics()

    total = len(transactions)
    fraud_txns = [t for t in transactions if t.get("truth_fraud") == 1]
    legit_txns = [t for t in transactions if t.get("truth_fraud") == 0]
    fraud_count = len(fraud_txns)
    legit_count = len(legit_txns)

    amounts = [t.get("amount", 0) for t in transactions]
    fraud_amounts = [t.get("amount", 0) for t in fraud_txns]

    # ── Summary cards ──
    summary = {
        "total_transactions": total,
        "fraud_count": fraud_count,
        "legit_count": legit_count,
        "fraud_rate": round(fraud_count / total * 100, 2) if total else 0,
        "total_amount": round(sum(amounts), 2),
        "avg_amount": round(sum(amounts) / total, 2) if total else 0,
        "fraud_amount": round(sum(fraud_amounts), 2),
        "avg_fraud_amount": round(sum(fraud_amounts) / fraud_count, 2) if fraud_count else 0,
    }

    # ── Confusion matrix ──
    tp = sum(1 for t in transactions if t.get("truth_fraud") == 1 and t.get("predicted_fraud") == 1)
    fp = sum(1 for t in transactions if t.get("truth_fraud") == 0 and t.get("predicted_fraud") == 1)
    fn = sum(1 for t in transactions if t.get("truth_fraud") == 1 and t.get("predicted_fraud") == 0)
    tn = sum(1 for t in transactions if t.get("truth_fraud") == 0 and t.get("predicted_fraud") == 0)

    precision = round(tp / (tp + fp), 4) if (tp + fp) > 0 else 0
    recall = round(tp / (tp + fn), 4) if (tp + fn) > 0 else 0
    accuracy = round((tp + tn) / total, 4) if total > 0 else 0
    f1 = round(2 * tp / (2 * tp + fp + fn), 4) if (2 * tp + fp + fn) > 0 else 0

    confusion = {
        "tp": tp, "fp": fp, "fn": fn, "tn": tn,
        "precision": precision, "recall": recall,
        "accuracy": accuracy, "f1": f1,
    }

    # ── Fraud by MCC (top 15) ──
    mcc_stats = {}
    for t in transactions:
        mcc = str(t.get("mcc", "Unknown"))
        if mcc not in mcc_stats:
            mcc_stats[mcc] = {"total": 0, "fraud": 0, "label": MCC_LABELS.get(mcc, mcc)}
        mcc_stats[mcc]["total"] += 1
        if t.get("truth_fraud") == 1:
            mcc_stats[mcc]["fraud"] += 1

    for v in mcc_stats.values():
        v["fraud_rate"] = round(v["fraud"] / v["total"] * 100, 1) if v["total"] else 0

    fraud_by_mcc = sorted(mcc_stats.items(), key=lambda x: x[1]["fraud_rate"], reverse=True)[:15]
    fraud_by_mcc = [{"mcc": k, **v} for k, v in fraud_by_mcc]

    # ── Fraud by country ──
    country_stats = {}
    for t in transactions:
        c = t.get("country_code", "??")
        if c not in country_stats:
            country_stats[c] = {"total": 0, "fraud": 0}
        country_stats[c]["total"] += 1
        if t.get("truth_fraud") == 1:
            country_stats[c]["fraud"] += 1

    for v in country_stats.values():
        v["fraud_rate"] = round(v["fraud"] / v["total"] * 100, 1) if v["total"] else 0

    fraud_by_country = sorted(country_stats.items(), key=lambda x: x[1]["fraud_rate"], reverse=True)
    fraud_by_country = [{"country": k, **v} for k, v in fraud_by_country]

    # ── Fraud by amount bucket ──
    buckets = {"< $1K": {"total": 0, "fraud": 0}, "$1K–$5K": {"total": 0, "fraud": 0}, "> $5K": {"total": 0, "fraud": 0}}
    for t in transactions:
        amt = t.get("amount", 0)
        if amt < 1000:
            b = "< $1K"
        elif amt <= 5000:
            b = "$1K–$5K"
        else:
            b = "> $5K"
        buckets[b]["total"] += 1
        if t.get("truth_fraud") == 1:
            buckets[b]["fraud"] += 1

    for v in buckets.values():
        v["fraud_rate"] = round(v["fraud"] / v["total"] * 100, 1) if v["total"] else 0

    fraud_by_amount = [{"bucket": k, **v} for k, v in buckets.items()]

    # ── Fraud by channel ──
    channel_stats = {}
    for t in transactions:
        ch = t.get("payment_channel", "OTHER")
        if ch not in channel_stats:
            channel_stats[ch] = {"total": 0, "fraud": 0}
        channel_stats[ch]["total"] += 1
        if t.get("truth_fraud") == 1:
            channel_stats[ch]["fraud"] += 1

    for v in channel_stats.values():
        v["fraud_rate"] = round(v["fraud"] / v["total"] * 100, 1) if v["total"] else 0

    fraud_by_channel = [{"channel": k, **v} for k, v in channel_stats.items()]

    # ── Score distribution (histogram buckets) ──
    score_buckets = {f"{i/10:.1f}-{(i+1)/10:.1f}": 0 for i in range(10)}
    for t in transactions:
        prob = t.get("truth_score_prob", 0)
        idx = min(int(prob * 10), 9)
        key = f"{idx/10:.1f}-{(idx+1)/10:.1f}"
        score_buckets[key] += 1

    score_distribution = [{"range": k, "count": v} for k, v in score_buckets.items()]

    # ── Risk factor counts ──
    risk_counts = {"high_risk_mcc": 0, "cross_border": 0, "night_time": 0, "burst": 0, "high_amount": 0}
    for t in transactions:
        for rf in t.get("risk_factors", []):
            if rf.startswith("high_risk_mcc"):
                risk_counts["high_risk_mcc"] += 1
            elif rf == "cross_border":
                risk_counts["cross_border"] += 1
            elif rf == "night_time":
                risk_counts["night_time"] += 1
            elif rf.startswith("burst"):
                risk_counts["burst"] += 1
            elif rf == "high_amount":
                risk_counts["high_amount"] += 1

    # ── Hourly distribution ──
    hourly = {str(h): {"total": 0, "fraud": 0} for h in range(24)}
    for t in transactions:
        try:
            hr = str(datetime.fromisoformat(t.get("user_transaction_time", "")).hour)
            hourly[hr]["total"] += 1
            if t.get("truth_fraud") == 1:
                hourly[hr]["fraud"] += 1
        except Exception:
            pass

    hourly_data = [{"hour": int(k), "total": v["total"], "fraud": v["fraud"]} for k, v in sorted(hourly.items(), key=lambda x: int(x[0]))]

    return {
        "summary": summary,
        "confusion": confusion,
        "fraud_by_mcc": fraud_by_mcc,
        "fraud_by_country": fraud_by_country,
        "fraud_by_amount": fraud_by_amount,
        "fraud_by_channel": fraud_by_channel,
        "score_distribution": score_distribution,
        "risk_factors": risk_counts,
        "hourly": hourly_data,
    }


def _empty_analytics():
    return {
        "summary": {"total_transactions": 0, "fraud_count": 0, "legit_count": 0, "fraud_rate": 0,
                     "total_amount": 0, "avg_amount": 0, "fraud_amount": 0, "avg_fraud_amount": 0},
        "confusion": {"tp": 0, "fp": 0, "fn": 0, "tn": 0, "precision": 0, "recall": 0, "accuracy": 0, "f1": 0},
        "fraud_by_mcc": [], "fraud_by_country": [], "fraud_by_amount": [],
        "fraud_by_channel": [], "score_distribution": [], "risk_factors": {},
        "hourly": [],
    }


def _safe_float(val, default=0.0):
    try:
        return float(val)
    except (ValueError, TypeError):
        return default


def _track_burst(recent_ts: dict, card_id: str, ts_iso: str, window_sec=300, idle_reset=60) -> int:
    try:
        now_dt = datetime.fromisoformat(ts_iso)
    except Exception:
        return 1
    dq = recent_ts.setdefault(card_id, deque())
    if dq and (now_dt - dq[-1]).total_seconds() > idle_reset:
        dq.clear()
    dq.append(now_dt)
    cutoff = now_dt - timedelta(seconds=window_sec)
    while dq and dq[0] < cutoff:
        dq.popleft()
    return len(dq)
