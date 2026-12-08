import json, csv, time, random, uuid
from datetime import datetime, timezone
from pathlib import Path

BASE_VOL = Path("/Volumes/streaming_demo/trading/landing_zone")
STREAM_DIR = BASE_VOL / "stream_trades"
BATCH_DIR = BASE_VOL / "batch_counterparties"
STREAM_DIR.mkdir(parents=True, exist_ok=True)
BATCH_DIR.mkdir(parents=True, exist_ok=True)

# 1. Drop Batch Counterparty & Risk Limit Reference File
counterparties = [
    {"cpty_id": "CPTY-101", "cpty_name": "Apex Capital", "tier": "Tier-1", "max_notional_usd": 5000000},
    {"cpty_id": "CPTY-102", "cpty_name": "Meridian Funds", "tier": "Tier-2", "max_notional_usd": 2000000},
    {"cpty_id": "CPTY-103", "cpty_name": "Vanguardia Holdings", "tier": "Tier-1", "max_notional_usd": 10000000},
]
batch_file = BATCH_DIR / f"counterparty_limits_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}.csv"
with open(batch_file, "w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=counterparties[0].keys())
    writer.writeheader()
    writer.writerows(counterparties)
print(f"Wrote batch file: {batch_file}")

# 2. Emit 5 Micro-Batches of Streaming Trade & Model Risk Events (simulating Kafka/Event Hubs Capture)
desks = ["FI-Rates", "EQ-Derivatives", "FX-Spot"]
for batch_num in range(1, 6):
    events = []
    for _ in range(25):
        cpty = random.choice(["CPTY-101", "CPTY-102", "CPTY-103", "CPTY-999"])  # CPTY-999 tests quarantine/unmatched
        notional = round(random.uniform(100000, 6500000), 2)
        events.append({
            "event_id": str(uuid.uuid4()),
            "event_ts": datetime.now(timezone.utc).isoformat(),
            "desk": random.choice(desks),
            "cpty_id": cpty,
            "notional_usd": notional,
            "model_id": "MRM-VAR-2026-V2",
            "predicted_var_usd": round(notional * random.uniform(0.01, 0.04), 2),
            "source_topic": "prod.trades.executions.v1"
        })
    stream_file = STREAM_DIR / f"part-{batch_num:03d}-{int(time.time())}.json"
    with open(stream_file, "w") as f:
        for e in events:
            f.write(json.dumps(e) + "\n")
    print(f"Emitted micro-batch {batch_num}: {stream_file}")
    time.sleep(2)