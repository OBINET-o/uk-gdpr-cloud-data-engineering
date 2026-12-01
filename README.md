# Automating UK GDPR Compliance in Cloud Data Warehouses

**MSc Data Science project | UWE Bristol | Google Cloud Data Engineering**

## What is this project about?

Organisations often collect large amounts of customer information. Some of that information, such as identification numbers, may need protection before it is stored in a database. Checking every record manually can be difficult and time-consuming.

I built a system that automatically checks incoming data, hides selected sensitive-looking information, separates a record that breaks a predefined rule, and controls which records different users can see.

To test the system, I generated one million artificial customer-style records. No real person's personal data was used.

The project demonstrates how selected technical data protection controls can be automated. It is not a complete solution for legal UK GDPR compliance.

## Key results

| What I measured | Result |
|---|---:|
| Artificial records processed | 1,000,000 |
| Records stored in BigQuery | 999,999 |
| Deliberately created rule-breaking record separated | 1 |
| Redaction coverage across the three selected fields in stored records | 100% |
| Total batch processing time | 531.31 seconds (about 8 minutes 51 seconds) |
| Average processing rate | 1,882.14 records per second |
| Records visible to the restricted test account | 849,409 |
| Records hidden from the restricted test account | 150,590 |
| Median database lookup time | 1,036 ms (about 1.04 seconds) |

These are the results reported during my original MSc evaluation, not a new test of this portfolio copy.

## Project Dashboard

I created this dashboard using Google Looker Studio to present the results of my project in one place. It shows the number of records processed, data protection results, access control, detection accuracy and processing speed.

![UK GDPR Compliance Evaluation Dashboard](compliance-dashboard.png.png)

*Original Looker Studio dashboard from my MSc Data Science project at UWE Bristol.*

## How the system works

A data pipeline is a system that automatically moves and processes data from one place to another. My pipeline worked in the following stages:

1. **Set up the cloud environment:** I used Terraform to create the main storage and database resources using code.
2. **Generate test data:** I used Python to create one million artificial records, including one deliberately created rule-breaking record.
3. **Store the input:** Google Cloud Storage held the raw files before processing.
4. **Process and check the records:** I used Java, Apache Beam and Google Cloud Dataflow to process the files as a batch (a fixed collection of records).
5. **Separate the rule-breaking record:** The pipeline sent the deliberately marked record to a separate storage area called a quarantine bucket.
6. **Protect selected information:** Google Cloud Sensitive Data Protection checked three selected fields for National Insurance number-like, passport number-like and NHS number-like values. Matching values were replaced with `[REDACTED_UK_IDENTIFIER]` before entering the warehouse.
7. **Store the processed data:** BigQuery stored the remaining 999,999 records.
8. **Control access:** BigQuery Row-Level Security limited which records the restricted test account could see.
9. **Present the results:** Looker Studio displayed the original evaluation results in a dashboard.

## System architecture

The diagram shows how data moves through the system and where the protection checks take place.

```mermaid
flowchart TD
    T[Terraform: set up cloud resources] -.-> G[Cloud Storage: raw files]
    T -.-> Q[Cloud Storage: quarantine]
    T -.-> B[BigQuery: data warehouse]
    P[Python: generate 1 million artificial records] --> G
    G --> D[Apache Beam and Dataflow: process records]
    D --> C{Contains test violation marker?}
    C -->|Yes| Q
    C -->|No| R[Sensitive Data Protection: hide selected values]
    R --> B
    B --> A[Row-Level Security: control access]
    B --> L[Looker Studio: evaluation dashboard]
```

The original evaluated cloud environment used Google's London region (`europe-west2`).

## Technologies and skills demonstrated

| Technology | How I used it |
|---|---|
| Python | Created artificial test data and evaluated the identifier detectors. |
| Java | Wrote the main data processing program. |
| SQL | Queried the warehouse, checked results and tested access policies. |
| Terraform | Set up cloud infrastructure using code rather than manual configuration. |
| Google Cloud Storage | Held raw files and the separated test record. |
| Apache Beam | Defined the steps for processing the data. |
| Google Cloud Dataflow | Ran the processing program in the cloud. |
| Sensitive Data Protection | Detected and hid selected identifier-like values. |
| BigQuery | Stored and analysed the processed records. |
| Row-Level Security | Controlled which rows different users could see. |
| Looker Studio | Presented the original project results visually. |

## How accurately did the system detect sensitive-looking values?

I tested the detectors separately using 30 labelled examples. This was important because hiding information in every stored record does not prove that the detectors always identify the correct information.

| Measure | Result | What it means |
|---|---:|---|
| Precision | 75% | Three out of every four detected examples were intended to be detected. |
| Recall | 100% | None of the 15 positive test examples were missed. |
| F1 score | 85.71% | A combined measure of precision and recall. |

There were five false positives: ordinary test values that the detectors incorrectly treated as identifiers. This shows that the detection rules could be improved. The results apply to this small test, not every possible identifier.

## What did I learn?

This project gave me practical experience in building a cloud data pipeline, processing large datasets, automating infrastructure, protecting selected fields, testing access controls and measuring system performance. It also showed me why successful data processing and accurate detection need to be evaluated separately.

## Repository guide

| Folder or file | What you will find |
|---|---|
| `iacproject/` | Terraform configuration for the cloud infrastructure and the provider lock file. |
| `compliance-stream-gen/stream_injector.py` | Python program for generating and uploading artificial records. |
| `compliance-engine/` | Java processing code and Maven build configuration. |
| `compliance-engine/src/main/java/com/compliance/pipeline/ScalableComplianceEngine.java` | The final batch processing implementation. |
| `dlp-evaluation/` | Test examples, Python evaluation script and saved detector results. |
| `.gitignore` | Rules to help prevent generated and sensitive files from being committed. |

## Project limitations and future improvements

- The final tested pipeline processed files in batches. It was not tested as a continuously running real-time system.
- The detector evaluation used only 30 labelled examples. Larger and more varied tests would provide stronger evidence.
- The 100% redaction coverage refers only to the three selected fields in records admitted to BigQuery, not all personal information or perfect detector accuracy.
- Regional labels in the records were artificial labels used to test access permissions, not evidence of storage in different countries.
- The database lookup test was not a complete legal Subject Access Request.
- The project demonstrates selected technical controls, not complete legal UK GDPR compliance.

Future work could include improving detection rules, testing larger and more diverse datasets, and evaluating a real-time version of the pipeline.

## Deployment and Reproduction Notes

I built, deployed and tested this system on Google Cloud as part of my MSc Data Science project at UWE Bristol. This repository contains a cleaned version of that work for professional and educational purposes.

For security, I replaced my original cloud project ID with `your-gcp-project-id` and excluded Terraform state files, generated files and temporary files. The original academic archive retains the earlier experiments and development history.

Anyone who wants to run the project will need to set up their own Google Cloud project, enable the required services, configure access permissions and authentication, and prepare the storage, database and access policies.

Before running Terraform, review its storage and deletion settings. The raw-data bucket is configured to delete eligible files after 90 days, and some settings allow cloud resources and their contents to be deleted. Running cloud services may also incur charges.

You do not need to run the code to understand this project. The documentation explains how the system works and presents the results from my original evaluation.

The original Looker Studio dashboard images and standalone Row-Level Security SQL are not included in this portfolio copy.
