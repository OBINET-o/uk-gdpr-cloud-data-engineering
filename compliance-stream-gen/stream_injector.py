import json
import random
import time
import uuid
from google.cloud import storage

PROJECT_ID = "your-gcp-project-id"
BUCKET_NAME = f"uk-compliance-raw-landing-{PROJECT_ID}"

client = storage.Client(project=PROJECT_ID)
bucket = client.bucket(BUCKET_NAME)


def generate_ni_number():
    prefixes = ["QQ", "AA", "BB", "CC", "EE", "LL", "WW", "YY"]
    prefix = random.choice(prefixes)
    digits = (
        f"{random.randint(10, 99):02d}"
        f"{random.randint(10, 99):02d}"
        f"{random.randint(10, 99):02d}"
    )
    suffix = random.choice(["A", "B", "C", "D"])
    return f"{prefix}{digits}{suffix}"


def generate_passport():
    return f"{random.randint(100000000, 999999999)}"


def generate_nhs():
    return (
        f"{random.randint(100, 999)} "
        f"{random.randint(100, 999)} "
        f"{random.randint(1000, 9999)}"
    )


# Small test first.
# We will change this to 1_000_000 after confirming everything works.
total_rows = 1_000_000
batch_size = 10_000
rows_sent = 0

print(
    f"Starting ingestion simulation of {total_rows:,} records "
    f"into gs://{BUCKET_NAME}..."
)

names = [
    "Alice Smith",
    "John Davies",
    "Sarah Connor",
    "David Williams",
    "Emma Taylor",
]

while rows_sent < total_rows:
    batch_records = []

    for _ in range(batch_size):
        if rows_sent >= total_rows:
            break

        # Add one deliberately non-compliant record for later quarantine testing.
        if rows_sent == 4999:
            rec = {
                "transaction_id": "TXN_INTRUDER_5000",
                "user_name": "Adversarial Threat",
                "national_insurance_number": "toxic_injection_payload",
                "passport_id": "000000000",
                "nhs_number": "000 000 0000",
                "regional_consent_boundary": "us-east1",
            }
        else:
            rec = {
                "transaction_id": f"TXN_{uuid.uuid4().hex[:8].upper()}",
                "user_name": random.choice(names),
                "national_insurance_number": generate_ni_number(),
                "passport_id": generate_passport(),
                "nhs_number": generate_nhs(),
                "regional_consent_boundary": random.choices(
                    ["europe-west2", "us-east1", "asia-east1"],
                    weights=[85, 10, 5],
                    k=1,
                )[0],
            }

        batch_records.append(rec)
        rows_sent += 1

    batch_num = rows_sent // batch_size

    blob = bucket.blob(
        f"stream_inflow/batch_{batch_num:03d}.json"
    )

    ndjson_data = "\n".join(
        json.dumps(record) for record in batch_records
    )

    blob.upload_from_string(
        ndjson_data,
        content_type="application/x-ndjson",
    )

    print(
        f"Pushed batch {batch_num:03d} | "
        f"Total records sent: {rows_sent:,}/{total_rows:,}"
    )

    time.sleep(0.1)

print("Ingress stream simulation complete.")
