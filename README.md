# Smart Event-Driven Serverless AI Document Pipeline (AWS + FinOps)

![CI Status](https://github.com/AnkitPandey4/smart-serverless-ai-pipeline/actions/workflows/ci.yml/badge.svg)
![IaC](https://img.shields.io/badge/IaC-AWS%20SAM-FF9900)
![Runtime](https://img.shields.io/badge/Python-3.12%20(ARM64)-3776AB)
![FinOps](https://img.shields.io/badge/FinOps-Budget%20Fuse%20%2B%20Hash%20Cache-10B981)

A production-grade, event-driven serverless AI pipeline on AWS designed around **resilience under traffic bursts**, **privacy-first AI execution**, and **active FinOps cost engineering**—deployed end-to-end as Infrastructure as Code (AWS SAM) with automated CI testing.

> **[Launch Interactive 3D Architecture Explorer](https://ankitpandey4.github.io/smart-serverless-ai-pipeline/docs/architecture-3d.html)** *(after enabling GitHub Pages on `main / (root)`)*

---

## Architecture Overview

```mermaid
flowchart LR
    U["Client App"] -->|"1. POST /upload-url"| APIGW["API Gateway HTTP API"]
    APIGW --> PRE["Presign Lambda (ARM64)"]
    PRE -->|"2. 60s Pre-signed PUT (<=10 MB)"| U
    U -->|"3. Direct Upload"| S3IN["S3 Raw Bucket (30d Lifecycle)"]
    S3IN -->|"4. Object Created"| EB["EventBridge Rule"]
    EB --> SQS["SQS Main Queue"]
    SQS -->|"3 Retries Failed"| DLQ["SQS DLQ + CloudWatch Alarm"]
    SQS -->|"5. Batched (MaxConcurrency=5)"| WRK["Smart Worker Lambda (ARM64)"]

    WRK -->|"6. SHA-256 Cache Check"| DDB["DynamoDB (Single-Table + TTL)"]
    WRK -->|"7. Real-Time Budget Fuse"| DDB
    WRK -->|"8. PII Scrub + Tiered Router"| LLM["Amazon Bedrock (+ Guardrails)"]
    LLM -->|"9. Strict JSON (maxTokens=350)"| WRK
    WRK -->|"10a. Meta + Hash + Spend"| DDB
    WRK -->|"10b. Gzip Full Output"| S3OUT["S3 Output Bucket (90d Lifecycle)"]
    APIGW -->|"11. GET /summaries"| GET["GetSummary Lambda"]
    GET --> DDB
    GET --> S3OUT
cat << 'EOF' > README.md
# Smart Event-Driven Serverless AI Document Pipeline (AWS + FinOps)

![CI Status](https://github.com/AnkitPandey4/smart-serverless-ai-pipeline/actions/workflows/ci.yml/badge.svg)
![IaC](https://img.shields.io/badge/IaC-AWS%20SAM-FF9900)
![Runtime](https://img.shields.io/badge/Python-3.12%20(ARM64)-3776AB)
![FinOps](https://img.shields.io/badge/FinOps-Budget%20Fuse%20%2B%20Hash%20Cache-10B981)

A production-grade, event-driven serverless AI pipeline on AWS designed around **resilience under traffic bursts**, **privacy-first AI execution**, and **active FinOps cost engineering**—deployed end-to-end as Infrastructure as Code (AWS SAM) with automated CI testing.

> **[Launch Interactive 3D Architecture Explorer](https://ankitpandey4.github.io/smart-serverless-ai-pipeline/docs/architecture-3d.html)** *(after enabling GitHub Pages on `main / (root)`)*

---

## Architecture Overview

```mermaid
flowchart LR
    U["Client App"] -->|"1. POST /upload-url"| APIGW["API Gateway HTTP API"]
    APIGW --> PRE["Presign Lambda (ARM64)"]
    PRE -->|"2. 60s Pre-signed PUT (<=10 MB)"| U
    U -->|"3. Direct Upload"| S3IN["S3 Raw Bucket (30d Lifecycle)"]
    S3IN -->|"4. Object Created"| EB["EventBridge Rule"]
    EB --> SQS["SQS Main Queue"]
    SQS -->|"3 Retries Failed"| DLQ["SQS DLQ + CloudWatch Alarm"]
    SQS -->|"5. Batched (MaxConcurrency=5)"| WRK["Smart Worker Lambda (ARM64)"]

    WRK -->|"6. SHA-256 Cache Check"| DDB["DynamoDB (Single-Table + TTL)"]
    WRK -->|"7. Real-Time Budget Fuse"| DDB
    WRK -->|"8. PII Scrub + Tiered Router"| LLM["Amazon Bedrock (+ Guardrails)"]
    LLM -->|"9. Strict JSON (maxTokens=350)"| WRK
    WRK -->|"10a. Meta + Hash + Spend"| DDB
    WRK -->|"10b. Gzip Full Output"| S3OUT["S3 Output Bucket (90d Lifecycle)"]
    APIGW -->|"11. GET /summaries"| GET["GetSummary Lambda"]
    GET --> DDB
    GET --> S3OUT
```

---

## Engineering Trade-Offs

| Decision | Alternative Considered | Why This Design Wins in Production |
| :--- | :--- | :--- |
| **Pre-signed S3 PUT URLs** | Upload bytes through API Gateway + Lambda | Bypasses API Gateway's 10 MB payload ceiling, eliminates Lambda streaming compute cost, and enforces size/extension validation upfront. |
| **EventBridge + SQS + DLQ** | Direct `S3 -> Lambda` notification | Prevents concurrent Bedrock throttling under burst uploads (`BatchSize: 5`, `MaximumConcurrency: 5`), supports `ReportBatchItemFailures`, and quarantines malformed files in DLQ after 3 attempts. |
| **API Gateway HTTP API (v2)** | REST API (v1) | Lower latency and ~70% lower API Gateway request cost for simple JSON endpoints. |
| **DynamoDB + S3 Split Storage** | Storing full extracted text in DynamoDB | Keeps DynamoDB items compact (`< 2 KB`) to minimize write/read costs while storing `gzip`-compressed full payloads cheaply in S3. |
| **DynamoDB Budget Fuse** | AWS Budgets email alert alone | AWS Budgets lags billing pipelines by hours; an atomic DynamoDB counter blocks runaway AI calls in real time *before* `bedrock.converse()` runs. |

---

## 7-Layer FinOps Cost Optimization Strategy

1. **SHA-256 Content-Hash Cache:** Normalizes text and checks `PK = HASH#<sha256>` in DynamoDB—identical re-uploads return cached summaries with **0 Bedrock tokens**.
2. **Real-Time Budget Fuse (Circuit Breaker):** Checks `BUDGET#<YYYY-MM-DD>` against `DAILY_CAP_USD` before every LLM call and atomically increments `estimated_spend_usd` + `total_tokens` after inference.
3. **Dynamic Model Tiering:** Estimates token volume (`len(text) // 4`) and routes concise docs (`<= 2,500` est. tokens) to `amazon.nova-micro-v1:0` and larger docs to `amazon.nova-lite-v1:0`.
4. **Strict Output Token Budgeting:** Enforces structured JSON (`summary`, `key_points`, `action_items`) with `maxTokens: 350` to cap higher-priced output tokens.
5. **ARM64 (Graviton2) Compute:** All 3 Lambdas run on `arm64` for superior price-performance.
6. **Storage Lifecycle & DynamoDB TTL:** Raw uploads expire after 30 days, S3 outputs expire after 90 days, cache entries expire in 7 days, and job records expire in 90 days.
7. **Zero Idle Infrastructure:** `PAY_PER_REQUEST` DynamoDB, HTTP API, SQS, and Lambda incur `$0` fixed server charges when idle.

---

## Failure Modes & Security Posture

| Scenario | System Behavior | Guard / Mechanism |
| :--- | :--- | :--- |
| **Duplicate Document** | Returns cached summary immediately (`COMPLETED_CACHED`) | SHA-256 lookup in DynamoDB |
| **Corrupted / Binary File** | Fails cleanly, isolates failing item, retries 3x → moves to `DocDLQ` | `ReportBatchItemFailures` + `RedrivePolicy` + `DLQDepthAlarm` |
| **Daily Spend Cap Reached** | Stops *before* Bedrock inference (`PAUSED_BUDGET_LIMIT`) | Synchronous DynamoDB `BUDGET#<date>` fuse |
| **PII in Uploaded Docs** | Scrubs emails/phones before LLM prompt + optional Bedrock Guardrails | Regex sanitizer + `AWS::Bedrock::Guardrail` (`EnableGuardrail=true`) |
| **Over-Privileged Access** | Each Lambda scoped strictly to its exact bucket/prefix, table, and actions | Least-privilege IAM statements in `template.yaml` |

---

## DynamoDB Single-Table Schema (`PipelineTable`)

| Entity | Partition Key (`PK`) | Sort Key (`SK`) | Key Attributes |
| :--- | :--- | :--- | :--- |
| **Document Job** | `USER#<user_id>` | `DOC#<iso_ts>#<doc_id>` | `doc_id`, `status`, `cache_hit`, `model_used`, `short_summary`, `s3_output_key`, `cost_usd`, `latency_ms`, `ttl` |
| **Hash Cache** | `HASH#<sha256>` | `CACHE#V1` | `short_summary`, `s3_output_key`, `model_used`, `ttl` (7 days) |
| **Daily Budget Fuse** | `BUDGET#<YYYY-MM-DD>` | `COUNTER` | `estimated_spend_usd`, `total_tokens`, `request_count`, `ttl` (30 days) |

---

## Verified Testing & AWS Deployment Evidence

* **Automated CI Suite (`.github/workflows/ci.yml`):** Runs `pytest -v` (using `moto` to mock S3 & DynamoDB and `unittest.mock` for Bedrock runtime), `sam validate`, and `sam build` on every push.
  * Verified tests (`2 passed`): Pre-signed URL validation (rejects bad extensions/oversized files), PII redaction, Bedrock invocation + S3 gzip output, `$0` duplicate cache hit, `GetSummary` API retrieval, `batchItemFailures` DLQ routing, and Budget Fuse cutoff.
* **Live AWS Deployment (`smart-doc-pipeline` in `us-east-1`):**
  * Deployed via `sam deploy` creating API Gateway HTTP API, 2 encrypted private S3 buckets, EventBridge rule, SQS + DLQ, DynamoDB table, CloudWatch DLQ alarm, and 3 ARM64 Lambdas.
  * Verified live `POST /upload-url` → `PUT` direct S3 upload (`HTTP 200`) → EventBridge → SQS → `WorkerFunction` invocation → structured JSON CloudWatch logs → automatic 3-retry isolation into `DocDLQ` (while account Bedrock activation case is pending).

---

## Quickstart

```bash
# 1. Run local tests (zero AWS cost)
pip install pytest moto boto3 pypdf
pytest -v

# 2. Deploy to AWS
sam build
sam deploy --guided
```

---

## Screenshots & Demo

<!-- Add your AWS Console screenshots to docs/ and uncomment:
![CloudFormation Stack](docs/stack.png)
![AWS Services](docs/services.png)
![DynamoDB & CloudWatch](docs/dynamodb.png)
-->
