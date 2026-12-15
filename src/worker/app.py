import gzip
import hashlib
import io
import json
import os
import re
import time
from datetime import datetime, timezone
from decimal import Decimal
from urllib.parse import unquote_plus

import boto3
from pypdf import PdfReader

# Approximate USD per 1,000 tokens for real-time Budget Fuse accounting
MODEL_RATES_PER_1K = {
    "amazon.nova-micro-v1:0": {"in": Decimal("0.000035"), "out": Decimal("0.00014")},
    "amazon.nova-lite-v1:0": {"in": Decimal("0.00006"), "out": Decimal("0.00024")},
}
DEFAULT_RATE = {"in": Decimal("0.0001"), "out": Decimal("0.0004")}


def _log(level: str, event_name: str, **fields):
    print(json.dumps({"level": level, "event": event_name, **fields}, default=str))


def _scrub_pii(text: str) -> str:
    text = re.sub(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}", "[EMAIL_REDACTED]", text)
    text = re.sub(r"\b(?:\+?\d{1,3}[-.\s]?)?\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4}\b", "[PHONE_REDACTED]", text)
    return text


def _parse_s3_location(record_body: str) -> tuple[str, str]:
    payload = json.loads(record_body)
    if "detail" in payload and "bucket" in payload["detail"]:
        bucket = payload["detail"]["bucket"]["name"]
        key = unquote_plus(payload["detail"]["object"]["key"])
        return bucket, key
    if "Records" in payload:
        s3_info = payload["Records"][0]["s3"]
        return s3_info["bucket"]["name"], unquote_plus(s3_info["object"]["key"])
    raise ValueError("Unsupported SQS message format")


def _extract_meta_from_key(s3_key: str) -> tuple[str, str]:
    parts = s3_key.split("/")
    user_id = parts[1] if len(parts) >= 3 else "demo"
    filename = parts[-1]
    doc_id = filename.split("__", 1)[0] if "__" in filename else hashlib.md5(s3_key.encode()).hexdigest()[:12]
    return user_id, doc_id


def _extract_text(raw_bytes: bytes, s3_key: str) -> str:
    if s3_key.lower().endswith(".pdf"):
        reader = PdfReader(io.BytesIO(raw_bytes))
        pages = [page.extract_text() or "" for page in reader.pages]
        text = "\n".join(pages)
    else:
        text = raw_bytes.decode("utf-8")
    normalized = " ".join(text.split())
    if not normalized:
        raise ValueError("Extracted document text is empty")
    return normalized


def _parse_llm_json(raw_text: str) -> dict:
    cleaned = raw_text.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", cleaned, flags=re.DOTALL).strip()
    try:
        data = json.loads(cleaned)
        if isinstance(data, dict) and "summary" in data:
            return data
    except json.JSONDecodeError:
        pass
    return {"summary": cleaned[:500], "key_points": [], "action_items": []}


def _estimate_cost(model_id: str, in_tokens: int, out_tokens: int) -> Decimal:
    rates = MODEL_RATES_PER_1K.get(model_id, DEFAULT_RATE)
    cost = (Decimal(in_tokens) / Decimal(1000)) * rates["in"] + (Decimal(out_tokens) / Decimal(1000)) * rates["out"]
    return cost.quantize(Decimal("0.000001"))


def _process_single_record(record: dict):
    start = time.time()
    s3 = boto3.client("s3")
    ddb = boto3.resource("dynamodb")
    bedrock = boto3.client("bedrock-runtime")

    table_name = os.environ["TABLE_NAME"]
    output_bucket = os.environ["OUTPUT_BUCKET"]
    daily_cap = Decimal(os.environ.get("DAILY_CAP_USD", "1.00"))
    cheap_model = os.environ.get("CHEAP_MODEL_ID", "amazon.nova-micro-v1:0")
    smart_model = os.environ.get("SMART_MODEL_ID", "amazon.nova-lite-v1:0")
    guardrail_id = os.environ.get("GUARDRAIL_ID", "").strip()

    table = ddb.Table(table_name)
    bucket, s3_key = _parse_s3_location(record["body"])
    user_id, doc_id = _extract_meta_from_key(s3_key)

    obj = s3.get_object(Bucket=bucket, Key=s3_key)
    raw_bytes = obj["Body"].read()
    clean_text = _scrub_pii(_extract_text(raw_bytes, s3_key))
    doc_hash = hashlib.sha256(clean_text.encode("utf-8")).hexdigest()

    now_epoch = int(time.time())
    now_iso = datetime.now(timezone.utc).isoformat()
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    # 1. Hash Cache Check ($0 duplicate AI savings)
    cached = table.get_item(Key={"PK": f"HASH#{doc_hash}", "SK": "CACHE#V1"}).get("Item")
    if cached and int(cached.get("ttl", now_epoch + 1)) > now_epoch:
        table.put_item(Item={
            "PK": f"USER#{user_id}",
            "SK": f"DOC#{now_iso}#{doc_id}",
            "doc_id": doc_id,
            "s3_key": s3_key,
            "doc_hash": doc_hash,
            "status": "COMPLETED_CACHED",
            "cache_hit": True,
            "model_used": cached.get("model_used", "cached"),
            "short_summary": cached.get("short_summary", ""),
            "s3_output_key": cached.get("s3_output_key", ""),
            "cost_usd": Decimal("0"),
            "latency_ms": int((time.time() - start) * 1000),
            "ttl": now_epoch + 90 * 86400,
        })
        _log("INFO", "cache_hit", doc_id=doc_id, doc_hash=doc_hash, cost_usd=0)
        return

    # 2. Real-Time Budget Fuse Check (Circuit Breaker)
    budget_item = table.get_item(Key={"PK": f"BUDGET#{today_str}", "SK": "COUNTER"}).get("Item") or {}
    current_spend = Decimal(str(budget_item.get("estimated_spend_usd", "0")))
    if current_spend >= daily_cap:
        table.put_item(Item={
            "PK": f"USER#{user_id}",
            "SK": f"DOC#{now_iso}#{doc_id}",
            "doc_id": doc_id,
            "s3_key": s3_key,
            "doc_hash": doc_hash,
            "status": "PAUSED_BUDGET_LIMIT",
            "cache_hit": False,
            "short_summary": "Daily AI spend limit reached. Document paused safely.",
            "cost_usd": Decimal("0"),
            "latency_ms": int((time.time() - start) * 1000),
            "ttl": now_epoch + 90 * 86400,
        })
        _log("WARNING", "budget_fuse_tripped", doc_id=doc_id, current_spend=current_spend, daily_cap=daily_cap)
        return

    # 3. Tiered Model Router + Bedrock Guardrails
    truncated = clean_text[:24000]
    est_tokens = max(1, len(truncated) // 4)
    model_id = cheap_model if est_tokens <= 2500 else smart_model

    converse_kwargs = {
        "modelId": model_id,
        "system": [{
            "text": (
                "You are a concise document summarizer. Return ONLY valid JSON with keys: "
                "\"summary\" (max 3 sentences), \"key_points\" (list of up to 5 short strings), "
                "and \"action_items\" (list of short strings)."
            )
        }],
        "messages": [{"role": "user", "content": [{"text": f"Summarize this document:\n\n{truncated}"}]}],
        "inferenceConfig": {"maxTokens": 350, "temperature": 0.2},
    }
    if guardrail_id:
        converse_kwargs["guardrailConfig"] = {"guardrailIdentifier": guardrail_id, "guardrailVersion": "DRAFT"}

    resp = bedrock.converse(**converse_kwargs)
    ai_text = resp["output"]["message"]["content"][0]["text"]
    parsed = _parse_llm_json(ai_text)

    usage = resp.get("usage", {})
    in_tok = int(usage.get("inputTokens", est_tokens))
    out_tok = int(usage.get("outputTokens", 120))
    cost_usd = _estimate_cost(model_id, in_tok, out_tok)

    # 4. Split Storage (Compressed full output -> S3, compact metadata -> DynamoDB)
    s3_output_key = f"outputs/{user_id}/{doc_id}.json.gz"
    full_payload = {
        "doc_id": doc_id,
        "doc_hash": doc_hash,
        "model_used": model_id,
        "tokens": {"input": in_tok, "output": out_tok},
        "cost_usd": float(cost_usd),
        "result": parsed,
        "scrubbed_text_preview": truncated[:2000],
    }
    s3.put_object(
        Bucket=output_bucket,
        Key=s3_output_key,
        Body=gzip.compress(json.dumps(full_payload).encode("utf-8")),
        ContentType="application/json",
        ContentEncoding="gzip",
    )

    short_summary = str(parsed.get("summary", ""))[:500]
    latency_ms = int((time.time() - start) * 1000)

    table.put_item(Item={
        "PK": f"HASH#{doc_hash}",
        "SK": "CACHE#V1",
        "short_summary": short_summary,
        "s3_output_key": s3_output_key,
        "model_used": model_id,
        "ttl": now_epoch + 7 * 86400,
    })

    table.update_item(
        Key={"PK": f"BUDGET#{today_str}", "SK": "COUNTER"},
        UpdateExpression="ADD estimated_spend_usd :c, total_tokens :t, request_count :one SET #ttl = :ttl",
        ExpressionAttributeNames={"#ttl": "ttl"},
        ExpressionAttributeValues={
            ":c": cost_usd,
            ":t": Decimal(in_tok + out_tok),
            ":one": Decimal(1),
            ":ttl": now_epoch + 30 * 86400,
        },
    )

    table.put_item(Item={
        "PK": f"USER#{user_id}",
        "SK": f"DOC#{now_iso}#{doc_id}",
        "doc_id": doc_id,
        "s3_key": s3_key,
        "doc_hash": doc_hash,
        "status": "COMPLETED",
        "cache_hit": False,
        "model_used": model_id,
        "short_summary": short_summary,
        "s3_output_key": s3_output_key,
        "cost_usd": cost_usd,
        "latency_ms": latency_ms,
        "ttl": now_epoch + 90 * 86400,
    })

    _log("INFO", "doc_processed", doc_id=doc_id, model_id=model_id, in_tokens=in_tok, out_tokens=out_tok, cost_usd=cost_usd, latency_ms=latency_ms)


def lambda_handler(event, context):
    failures = []
    for record in event.get("Records", []):
        try:
            _process_single_record(record)
        except Exception as exc:
            _log("ERROR", "record_failed", message_id=record.get("messageId"), error=str(exc))
            failures.append({"itemIdentifier": record["messageId"]})
    return {"batchItemFailures": failures}
