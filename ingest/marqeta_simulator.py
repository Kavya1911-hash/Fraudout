from datetime import datetime, timezone, timedelta
from collections import deque
from dotenv import load_dotenv
import os, requests, time, random, json, uuid, argparse

# ──────────────────────────────────────────────
# CLI argument parsing (must come before module-level side-effects)
# ──────────────────────────────────────────────
def parse_args():
    parser = argparse.ArgumentParser(
        description="FraudOut Transaction Simulator",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Offline simulation — no Marqeta API, no Kafka
  python ingest/marqeta_simulator.py --offline --count 10

  # Offline with slower pace
  python ingest/marqeta_simulator.py --offline --count 50 --interval 2

  # Live mode (requires .env with real Marqeta creds + running Kafka)
  python ingest/marqeta_simulator.py
        """,
    )
    parser.add_argument(
        "--offline", action="store_true",
        help="Run in offline simulation mode (no Marqeta API or Kafka needed)"
    )
    parser.add_argument(
        "--count", type=int, default=20,
        help="Number of transactions to generate in offline mode (default: 20, 0 = infinite)"
    )
    parser.add_argument(
        "--interval", type=float, default=1.0,
        help="Mean seconds between transactions in offline mode (default: 1.0)"
    )
    parser.add_argument(
        "--no-file", action="store_true",
        help="In offline mode, skip writing output file (console only)"
    )
    return parser.parse_args()


# Load environment variables from .env file
load_dotenv()

BASE = os.getenv("MARQETA_BASE_URL")
KEY = os.getenv("MARQETA_API_KEY")
SECRET = os.getenv("MARQETA_API_SECRET")
TXN_POST_PATH = os.getenv("TXN_POST_PATH")
CARD_TOKEN = os.getenv("MARQETA_CARD_TOKEN")
MEAN_INTERVAL = float(os.getenv("SIM_INTERVAL_SEC", 5))
CURRENCY = os.getenv("CURRENCY", "USD")

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
KAFKA_TOPICS = os.getenv("KAFKA_TOPICS")

PRODUCER_ID = os.getenv("PRODUCER_ID", "default")

# Poisson distribution for number of transactions per interval (lambda=1)
def poisson_sleep(mean_interval=MEAN_INTERVAL):
    lam = 1 / max(mean_interval, 0.001) # avoid division by zero
    return random.expovariate(lam)

########## Generating random transaction data ##########
# Constants for transaction simulation
# Sample MCC codes for transaction simulation
MCC_CODES = [
    4112,  # Passenger Railways
    4119,  # Ambulance Services
    4121,  # Taxicabs and Limousines
    4131,  # Bus Lines
    4411,  # Cruise Lines
    4457,  # Boat Rentals and Leases
    4511,  # Airlines, Air Carriers
    4582,  # Airports, Flying Fields
    4722,  # Travel Agencies and Tour Operators
    4789,  # Transportation Services, Not Elsewhere Classified
    4812,  # Telecommunication Equipment and Telephone Sales
    4814,  # Telecommunication Services
    4816,  # Computer Network/Information Services
    4819,  # Cable and Other Pay Television Services
    4829,  # Cable, Satellite, and Other Pay Television and Radio Services
    4900,  # Utilities - Electric, Gas, Water, Sanitary
    5013,  # Motor Vehicle Supplies and New Parts
    5021,  # Office and Commercial Furniture
    5039,  # Construction Materials, Not Elsewhere Classified
    5045,  # Computers, Computer Peripheral Equipment, Software
    5094,  # Precious Stones, Metals, Jewelry
    5099,  # Durable Goods, Not Elsewhere Classified
    5111,  # Stationery, Office Supplies, Printing and Writing Paper
    5122,  # Drugs, Drug Proprietaries, and Druggist Sundries
    5131,  # Piece Goods, Notions, and Other Dry Goods
    5411,  # Grocery Stores, Supermarkets
    5592,  # Motor Vehicle Supplies and New Parts
    5712,  # Furniture, Home Furnishings, and Equipment
    5812,  # Eating Places, Restaurants
    5814,  # Fast Food Restaurants
    5912,  # Drug Stores and Pharmacies
    5933,  # Used Merchandise and Secondhand Stores
    5942,  # Book Stores, Amazon.com
    5960,  # Direct Marketing - Insurance Services
    5962,  # Direct Marketing - Travel Related Arrangements
    5963,  # Direct Marketing - Catalog Merchants
    5964,  # Direct Marketing - Continuity/Subscription Merchants
    5965,  # Direct Marketing - Combination Catalog and Retail Merchants
    5966,  # Direct Marketing - Outbound Telemarketing Merchants
    5967,  # Direct Marketing - Inbound Telemarketing Merchants
    5968,  # Direct Marketing - Continuity/Subscription Merchants
    5969,  # Direct Marketing - Other Direct Marketers
    5970,  # Artist's Supply and Craft Shops
    5972,  # Art Dealers and Galleries
    5993,  # Cigar Stores and Stands
    5999,  # Miscellaneous and Specialty Retail Stores
    6011,  # Automated Cash Disbursements
    6012,  # Financial Institutions - Merchandise and Services
    6051,  # Non-Financial Institutions - Foreign Currency, Money Orders (not wire transfer), and Travelers Cheques
    6211,  # Security Brokers/Dealers
    6300,  # Insurance Sales, Underwriting, and Premiums
    6540,  # Stored Value Card Purchase/Load
    7011,  # Lodging - Hotels, Motels, Resorts
    7012,  # Timeshares
    7032,  # Sporting and Recreational Camps
    7210,  # Laundry, Cleaning Services
    7230,  # Beauty and Barber Shops
    7273,  # Dating and Escort Services
    7276,  # Tax Preparation Services
    7277,  # Counseling Services - Debt, Marriage, Personal
    7299,  # Miscellaneous Personal Services
    7311,  # Advertising Services
    7321,  # Consumer Credit Reporting Agencies
    7333,  # Commercial Photography
    7342,  # Exterminating Services
    7352,  # Equipment Rental and Leasing
    7361,  # Employment Agencies
    7372,  # Computer Programming Services
    7399,  # Business Services (Not Elsewhere Classified)
    7519,  # Automotive Rental and Leasing
    7523,  # Parking Lots and Garages
    7531,  # Automotive Body Repair Shops
    7841,  # Video Tape Rental Stores
    7911,  # Dance Halls, Studios, and Schools
    7922,  # Theatrical Producers (Except Motion Pictures)
    7929,  # Bands, Orchestras, Entertainers (Not Elsewhere Classified)
    7933,  # Bowling Alleys
    7991,  # Tourist Attractions and Exhibits
    7993,  # Coin-Operated Devices (Not Elsewhere Classified)
    7994,  # Video Game Arcades/Establishments
    7995,  # Gambling Transactions
    7996,  # Amusement Parks, Carnivals, Circuses, Fortune Tellers
    7997,  # Clubs (Card, Social, Athletic)
    7998,  # Aquariums, Seaquariums, Dolphinariums
    7999,  # Recreation Services (Not Elsewhere Classified)
    8221,  # Educational Services (Not Elsewhere Classified)
    8241,  # Correspondence Schools
    8244,  # Business and Secretarial Schools
    8249,  # Vocational and Trade Schools
    9223,  # Bail and Bond Payments
    9311,  # Tax Payments
    9399,  # Government Services (Not Elsewhere Classified)
    9402,  # Postal Services - Government Only
]

# High-risk MCC codes for transaction simulation. From High-Risk Merchant Category Codes (https://www.payprin.com/resources/high-risk-merchant-category-codes-mcc)
HIGH_RISK_MCC = {
    "4112", # Passenger railways
    "4121", # Taxicabs & limousines
    "4131", # Bus lines
    "4411", # Cruise lines
    "4511", # Airlines, air carriers
    "4722", # Travel agencies & tour operators
    "4812", # Telecommunication equipment & telephone sales
    "4814", # Telecommunication services
    "4816", # Computer network/information services
    "4829", # Money transfer
    "5094", # Precious stones, metals, jewelry
    "5122", # Drugs & sundries
    "5592", # Motor vehicle supplies & new parts
    "5712", # Furniture, home furnishings, & equipment
    "5912", # Drug stores & pharmacies
    "5933", # Pawn shops
    "5960", "5962", "5963", "5964", "5965", "5966", "5967", "5968", "5969", # Direct marketing categories
    "5972", # Art dealers & galleries
    "5993", # Tobacco/vape
    "5999", # Firearms & specialty retail
    "6051", # Quasi-cash, money orders
    "6211", # Securities dealers
    "6540", # Stored value / prepaid load
    "7012", # Timeshares
    "7273", "7277", # Dating / counseling services
    "7361", # Employment agencies
    "7519", # Automotive rental/leasing
    "7841", # Video tape rental
    "7922", # Theatrical producers
    "7993", # Coin-operated devices
    "7994", "7997", # Gaming, clubs
    "9223", # Bail/bond payments
    "9399", # Government services (catch-all)
}

# Sample country codes for transaction simulation
COUNTRIES_CODES = [
    "US", "CA", "GB", "FR", "DE", "IT", "ES", "AU", "JP", "CN", "IN", "BR", "MX", "RU", "ZA", "NG", "EG", "TR", "SA", "AE", "KR"
]

# Sample channels for transaction simulation
CHANNELS = [
    "ECOMM", # e-commerce
    "POS", # point of sale
    "MOTO", # mail order / telephone order
    "ATM", # automated teller machine
    "IVR", # interactive voice response
    "OTHER", # other
    "INAPP" # in-app
    ]

SYNTHETIC_CARD_POOL = [f"SYNTH_CARD_{i:04d}" for i in range(10)]

# Function to get the current time in ISO 8601 format with timezone info. For example: '2023-10-05T14:48:00+00:00'.
def generate_present_iso():
    return datetime.now(timezone.utc).isoformat()

# Function to generate a random transaction amount
def generate_amount():
    return round(random.uniform(1.00, 9999.99), 2)

# Function to generate a random merchant
def generate_merchant():
    return  {
        "mid": f"M{random.randint(100000, 999999)}",
        "mcc": random.choice(MCC_CODES),
    }

# Function to generate a random geolocation
def generate_geolocation():
    lat = round(random.uniform(-60.00,60.00), 6)
    lon = round(random.uniform(-180.00,180.00), 6)
    return lat, lon

def assign_true_fraud(txn, last_txn=None, recent_same_card_count: int = 1) -> dict:
    """
    Rule-based truth label injection.
    Returns txn with event_metadata.truth_fraud (0/1) and truth_score_prob (float).
    Rules:
      - Baseline 2%
      - High-risk MCC +10%~20%
      - Cross-border +15% (if last_txn country exists and differs)
      - Night-time UTC (23-06) +5%
      - Same-card burst (>=4 within simple count) +25%
      - High-amount (>=5000) +10%
    The probabilities are additive, capped at 95%.
    Randomness is introduced in high-risk MCC adjustment.
    """

    base_fraud_prob = 0.02

    try:
        mcc = str(txn['card_acceptor']['mcc'])
    except Exception:
        mcc = ""

    # High-risk MCC
    if mcc in HIGH_RISK_MCC:
        base_fraud_prob += random.uniform(0.10, 0.20)

    # Cross-border transaction
    if last_txn:
        last_tx_country = last_txn.get('event_metadata', {}).get('country_code')
        curr_tx_country = txn.get('event_metadata', {}).get('country_code')
        if last_tx_country and curr_tx_country and last_tx_country != curr_tx_country:
            base_fraud_prob += 0.15

    # Night-time transaction (UTC 23:00 - 06:00)
    try:
        tx_time = datetime.fromisoformat(txn['user_transaction_time'])
        if tx_time.hour >= 23 or tx_time.hour < 6:
            base_fraud_prob += 0.10
    except Exception:
        pass

    # Same-card burst (>=4 transactions within simple count)
    if recent_same_card_count >= 4:
        base_fraud_prob += 0.25

    # High-amount transaction (>=5000)
    try:
        if txn['amount'] >= 5000:
            base_fraud_prob += 0.10
    except Exception:
        pass

    # Cap the probability at 99%. Return the minimum of base_fraud_prob and 0.95
    base_fraud_prob = min(base_fraud_prob, 0.95)

    # Assign truth label based on probability
    is_fraud = 1 if base_fraud_prob > random.random() else 0 # random.random() gives [0.0, 1.0]
    txn.setdefault('event_metadata', {})["truth_fraud"] = is_fraud # setdefault to ensure event_metadata exists
    txn['event_metadata']["truth_score_prob"] = round(base_fraud_prob, 4) # rounded to 4 decimal places

    return txn


# Function to build the transaction payload
def build_payload():
    tx_time = generate_present_iso()
    tx_amount = generate_amount()
    tx_merchant = generate_merchant()
    tx_lat, tx_lon = generate_geolocation()
    tx_country = random.choice(COUNTRIES_CODES)
    tx_channel = random.choice(CHANNELS)
    tx_synthetic_card_id = random.choice(SYNTHETIC_CARD_POOL)

    payload = {
        "type": "authorization",
        "card_token": CARD_TOKEN,
        "network": "VISA",
        "amount": tx_amount,
        "currency": CURRENCY,
        "user_transaction_time": tx_time,
        "card_acceptor": {
            "mid": tx_merchant["mid"],
            "mcc": tx_merchant["mcc"],
        },
        "transaction_metadata":  {
            "payment_channel": tx_channel
        }, 
        "event_metadata": { # Later enrich and send to Kafka
            "device_id": str(uuid.uuid4()),
            "synthetic_card_id": tx_synthetic_card_id,
            "country_code": tx_country,
            "payment_channel": tx_channel,
            "lat": tx_lat,
            "lon": tx_lon,
            "producer_id": PRODUCER_ID
        }
    }

    return payload

def enrich_kafka_data(response_json: dict, original_payload: dict) -> dict:
    event_metadata = original_payload.get("event_metadata",{})
    response_json["event_metadata"] = {
            "device_id": event_metadata.get("device_id"),
            "synthetic_card_id": event_metadata.get("synthetic_card_id"),
            "country_code": event_metadata.get("country_code"),
            "payment_channel": event_metadata.get("payment_channel"),
            "lat": event_metadata.get("lat"),
            "lon": event_metadata.get("lon"),
            "truth_fraud": event_metadata.get("truth_fraud"), 
            "truth_score_prob": event_metadata.get("truth_score_prob"),
            "producer_id": event_metadata.get("producer_id")
    }
    return response_json

# Post the transaction to Marqeta API
def post_transaction(session, payload: dict, producer=None) -> dict:
    url = f"{BASE}{TXN_POST_PATH}"
    headers = {
        "Content-Type": "application/json"
    }
    response = session.post(url, auth=(KEY, SECRET), headers=headers, data=json.dumps(payload))
    if response.status_code == 200 or response.status_code == 201:
        response_json = response.json()
        txn_key = response_json.get("transaction",{}).get("token","")
        response_json = enrich_kafka_data(response_json, payload)
        # Send the transaction data to Kafka topic(s)
        if producer:
            try:
                producer.send(KAFKA_TOPICS, key=txn_key, value=response_json) # asynchronous
                producer.flush(timeout=2.0) # ensure all messages are sent within 2 seconds
                print(f"Sent transaction to Kafka topic(s) {KAFKA_TOPICS}")
            except Exception as e:
                print(f"Error sending to Kafka: {e}")

        return response_json
    else:
        print(f"Error posting transaction: {response.status_code} - {response.text}")
        return None

# Same-card rapid transactions tracking state, per-card deque of recent timestamps
recent_ts = {}  # dict: card_token -> deque[datetime]
WINDOW_SEC = 300       # 5 minutes window
IDLE_RESET_SEC = 60    # exceeding this idle time resets the deque

# Track recent transaction counts per card_token
def track_recent_counts(card_token: str, ts_iso: str) -> int:
    """
    Update the timestamp deque for a card and return the count within the window.
    - If the gap from the last timestamp exceeds IDLE_RESET_SEC, clear the deque (to avoid slow accumulation false positives)
    - Remove old timestamps outside the window
    """
    now_dt = datetime.fromisoformat(ts_iso)
    dq = recent_ts.setdefault(card_token, deque())

    if dq and (now_dt - dq[-1]).total_seconds() > IDLE_RESET_SEC:
        dq.clear()

    dq.append(now_dt)

    cutoff = now_dt - timedelta(seconds=WINDOW_SEC)
    while dq and dq[0] < cutoff:
        dq.popleft()

    if not dq:
        recent_ts.pop(card_token, None)

    return len(dq)


# ──────────────────────────────────────────────
# Offline simulation: build a fake Marqeta-style response
# ──────────────────────────────────────────────
def simulate_response(payload: dict) -> dict:
    """
    Build a fake response that mirrors the structure Marqeta would return.
    This lets the downstream Spark pipeline parse the same JSON shape.
    """
    txn_token = str(uuid.uuid4())
    now_iso = datetime.now(timezone.utc).isoformat()

    response = {
        "transaction": {
            "type": payload.get("type", "authorization"),
            "token": txn_token,
            "amount": payload.get("amount", 0.0),
            "network": payload.get("network", "VISA"),
            "created_time": now_iso,
            "user_transaction_time": payload.get("user_transaction_time", now_iso),
            "currency_code": payload.get("currency", CURRENCY),
            "state": "COMPLETION",
            "user_token": f"USER_{random.randint(1000, 9999)}",
            "card_token": payload.get("card_token", "OFFLINE_CARD"),
            "card_acceptor": payload.get("card_acceptor", {}),
        },
        "event_metadata": payload.get("event_metadata", {}),
    }
    return response


# ──────────────────────────────────────────────
# Main entry points
# ──────────────────────────────────────────────
def main_online():
    """Original live mode: POST to Marqeta API → Kafka."""
    from kafka import KafkaProducer

    # Validate required env vars for live mode
    if not all([BASE, KEY, SECRET, TXN_POST_PATH, CARD_TOKEN]):
        raise SystemExit("Missing one or more required environment variables for live mode.\n"
                         "Hint: run with --offline to skip API/Kafka requirements.")

    # Kafka Message Producer
    producer = KafkaProducer(
        bootstrap_servers = KAFKA_BOOTSTRAP_SERVERS,
        value_serializer = lambda v: json.dumps(v).encode('utf-8'),
        key_serializer = lambda k: json.dumps(k).encode('utf-8'),
        linger_ms = 10,
        acks = -1,
        retries = 5
    )

    print(f"Posting simulated transactions to Marqeta API — {BASE}{TXN_POST_PATH}")
    last_txn = None
    with requests.Session() as session:
        while True:
            try:
                payload = build_payload()
                count_in_window = track_recent_counts(
                    payload.get("event_metadata", {}).get("synthetic_card_id"),
                    payload['user_transaction_time']
                )
                payload = assign_true_fraud(payload, last_txn, recent_same_card_count=count_in_window)
                response = post_transaction(session, payload, producer=producer)
                if response:
                    print(f"Posted transaction: {json.dumps(response)}")
                    last_txn = payload

            except Exception as e:
                print(f"Error: {e}")

            time.sleep(poisson_sleep(MEAN_INTERVAL))


def main_offline(count: int = 20, interval: float = 1.0, write_file: bool = True):
    """
    Offline simulation mode: generate transactions locally.
    No Marqeta API, no Kafka — just realistic data to your console and a file.
    """
    output_dir = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "output")
    output_path = os.path.join(output_dir, "sim_transactions.jsonl")

    if write_file:
        os.makedirs(output_dir, exist_ok=True)

    infinite = (count == 0)
    generated = 0
    fraud_count = 0
    last_txn = None

    banner = f"""
╔══════════════════════════════════════════════════════╗
║          FraudOut  —  Offline Simulation Mode        ║
╠══════════════════════════════════════════════════════╣
║  Transactions : {"infinite (Ctrl+C to stop)" if infinite else f"{count:<34}"}║
║  Interval     : {f"~{interval}s (Poisson)":<34}║
║  Output file  : {("disabled" if not write_file else "output/sim_transactions.jsonl"):<34}║
╚══════════════════════════════════════════════════════╝
"""
    print(banner)

    file_handle = None
    if write_file:
        file_handle = open(output_path, "w", encoding="utf-8")

    try:
        while infinite or generated < count:
            payload = build_payload()
            card_id = payload.get("event_metadata", {}).get("synthetic_card_id")
            count_in_window = track_recent_counts(card_id, payload['user_transaction_time'])
            payload = assign_true_fraud(payload, last_txn, recent_same_card_count=count_in_window)

            # Build fake Marqeta-style response
            response = simulate_response(payload)

            # Enrich with event_metadata (same as live path)
            response = enrich_kafka_data(response, payload)

            generated += 1
            is_fraud = response.get("event_metadata", {}).get("truth_fraud", 0)
            fraud_count += is_fraud

            # Pretty console output
            txn = response.get("transaction", {})
            meta = response.get("event_metadata", {})
            fraud_flag = "🚨 FRAUD" if is_fraud else "✅ OK"
            print(
                f"[{generated:>4}] {fraud_flag}  "
                f"${txn.get('amount', 0):>9,.2f}  "
                f"MCC={txn.get('card_acceptor', {}).get('mcc', '?'):<5}  "
                f"Country={meta.get('country_code', '??')}  "
                f"Card={meta.get('synthetic_card_id', '?')}  "
                f"Prob={meta.get('truth_score_prob', 0):.3f}"
            )

            # Write to file
            if file_handle:
                file_handle.write(json.dumps(response) + "\n")

            last_txn = payload

            if infinite or generated < count:
                time.sleep(poisson_sleep(interval))

    except KeyboardInterrupt:
        print("\n\n⏹  Simulation stopped by user.")

    finally:
        if file_handle:
            file_handle.close()

    # Summary
    fraud_rate = (fraud_count / generated * 100) if generated > 0 else 0
    print(f"""
═══════════════════════════════════════
  Simulation Complete
  Total transactions : {generated}
  Fraudulent         : {fraud_count} ({fraud_rate:.1f}%)
  Legitimate         : {generated - fraud_count} ({100 - fraud_rate:.1f}%)
{"  Output file        : " + output_path if write_file else ""}
═══════════════════════════════════════
""")


if __name__ == "__main__":
    args = parse_args()

    if args.offline:
        main_offline(
            count=args.count,
            interval=args.interval,
            write_file=not args.no_file,
        )
    else:
        main_online()