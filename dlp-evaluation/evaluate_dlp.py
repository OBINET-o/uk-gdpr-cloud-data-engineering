import csv
from collections import defaultdict
from google.cloud import dlp_v2

PROJECT_ID = "your-gcp-project-id"
LOCATION = "europe-west2"
PARENT = f"projects/{PROJECT_ID}/locations/{LOCATION}"

CUSTOM_INFO_TYPES = [
    {
        "info_type": {"name": "SYNTHETIC_UK_NINO"},
        "regex": {"pattern": "[A-Z]{2}[0-9]{6}[A-D]"},
    },
    {
        "info_type": {"name": "SYNTHETIC_UK_PASSPORT"},
        "regex": {"pattern": "[0-9]{9}"},
    },
    {
        "info_type": {"name": "SYNTHETIC_UK_NHS_NUMBER"},
        "regex": {"pattern": "[0-9]{3} [0-9]{3} [0-9]{4}"},
    },
]

inspect_config = {
    "custom_info_types": CUSTOM_INFO_TYPES,
    "include_quote": True,
}

client = dlp_v2.DlpServiceClient()

results = []
counts = defaultdict(lambda: {"TP": 0, "FP": 0, "FN": 0, "TN": 0})

with open("labelled_test_cases.csv", newline="", encoding="utf-8") as f:
    reader = csv.DictReader(f)

    for row in reader:
        case_id = row["case_id"]
        text = row["text"]
        expected_type = row["expected_type"]
        should_detect = int(row["should_detect"])

        response = client.inspect_content(
            request={
                "parent": PARENT,
                "inspect_config": inspect_config,
                "item": {"value": text},
            }
        )

        detected_types = {
            finding.info_type.name
            for finding in response.result.findings
        }

        detected = 1 if expected_type in detected_types else 0

        if should_detect == 1 and detected == 1:
            outcome = "TP"
        elif should_detect == 0 and detected == 1:
            outcome = "FP"
        elif should_detect == 1 and detected == 0:
            outcome = "FN"
        else:
            outcome = "TN"

        counts[expected_type][outcome] += 1

        results.append({
            "case_id": case_id,
            "expected_type": expected_type,
            "should_detect": should_detect,
            "detected": detected,
            "outcome": outcome,
            "detected_types": ";".join(sorted(detected_types)),
        })

with open("dlp_case_results.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(
        f,
        fieldnames=[
            "case_id",
            "expected_type",
            "should_detect",
            "detected",
            "outcome",
            "detected_types",
        ],
    )
    writer.writeheader()
    writer.writerows(results)

def metrics(c):
    tp, fp, fn = c["TP"], c["FP"], c["FN"]

    precision = tp / (tp + fp) if (tp + fp) else 0
    recall = tp / (tp + fn) if (tp + fn) else 0
    f1 = (
        2 * precision * recall / (precision + recall)
        if (precision + recall)
        else 0
    )

    return precision, recall, f1

print("\n===== PER-DETECTOR RESULTS =====")

overall = {"TP": 0, "FP": 0, "FN": 0, "TN": 0}

for info_type, c in counts.items():
    precision, recall, f1 = metrics(c)

    print(f"\n{info_type}")
    print(
        f"TP={c['TP']} FP={c['FP']} "
        f"FN={c['FN']} TN={c['TN']}"
    )
    print(f"Precision={precision * 100:.2f}%")
    print(f"Recall={recall * 100:.2f}%")
    print(f"F1={f1 * 100:.2f}%")

    for key in overall:
        overall[key] += c[key]

precision, recall, f1 = metrics(overall)

print("\n===== OVERALL RESULTS =====")
print(
    f"TP={overall['TP']} FP={overall['FP']} "
    f"FN={overall['FN']} TN={overall['TN']}"
)
print(f"Precision={precision * 100:.2f}%")
print(f"Recall={recall * 100:.2f}%")
print(f"F1={f1 * 100:.2f}%")
print("\nDetailed case results written to dlp_case_results.csv")
