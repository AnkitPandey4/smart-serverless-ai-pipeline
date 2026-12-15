import importlib.util
import json
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import boto3
import pytest
from moto import mock_aws

ROOT = Path(__file__).resolve().parent.parent


def _load_module(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _sqs_s3_event(bucket: str, key: str, msg_id: str = "msg-1") -> dict:
    return {
        "Records": [{
            "messageId": msg_id,
            "body": json.dumps({
                "source": "aws.s3",
                "detail-type": "Object Created",
                "detail": {"bucket": {"name": bucket}, "object": {"key": key}},
            }),
        }]
    }


@pytest.fixture
def aws_env(monkeypatch):
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("RAW_BUCKET", "raw-test-bucket")
    monkeypatch.setenv("OUTPUT_BUCKET", "out-test-bucket")
    monkeypatch.setenv("TABLE_NAME", "PipelineTable")
    monkeypatch.setenv("DAILY_CAP_USD", "1.00")
    monkeypatch.setenv("MAX_FILE_BYTES", "10485760")


def _setup_aws():
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="raw-test-bucket")
    s3.create_bucket(Bucket="out-test-bucket")
    ddb = boto3.client("dynamodb", region_name="us-east-1")
    ddb.create_table(
        TableName="PipelineTable",
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[
            {"AttributeName": "PK", "AttributeType": "S"},
            {"AttributeName": "SK", "AttributeType": "S"},
        ],
        KeySchema=[
            {"AttributeName": "PK", "KeyType": "HASH"},
            {"AttributeName": "SK", "KeyType": "RANGE"},
        ],
    )
    return s3, boto3.resource("dynamodb", region_name="us-east-1").Table("PipelineTable")


@mock_aws
def test_presign_validation_and_success(aws_env):
    presign = _load_module("presign_app", "src/presign/app.py")

    bad_ext = presign.lambda_handler({"body": json.dumps({"filename": "virus.exe", "size_bytes": 100})}, None)
    assert bad_ext["statusCode"] == 400

    too_big = presign.lambda_handler({"body": json.dumps({"filename": "huge.pdf", "size_bytes": 99_000_000})}, None)
    assert too_big["statusCode"] == 400

    ok = presign.lambda_handler({"body": json.dumps({"user_id": "ankit", "filename": "notes.txt", "size_bytes": 512})}, None)
    assert ok["statusCode"] == 200
    body = json.loads(ok["body"])
    assert "upload_url" in body and body["s3_key"].startswith("uploads/ankit/")


@mock_aws
def test_worker_normal_pii_cache_budget_dlq_and_get_summary(aws_env, monkeypatch):
    s3, table = _setup_aws()
    worker = _load_module("worker_app", "src/worker/app.py")
    summary_api = _load_module("summary_app", "src/get_summary/app.py")

    mock_bedrock = MagicMock()
    mock_bedrock.converse.return_value = {
        "output": {"message": {"content": [{"text": json.dumps({
            "summary": "Cloud pipeline tested cleanly.",
            "key_points": ["Event-driven", "FinOps ready"],
            "action_items": ["Deploy with SAM"],
        })}]}},
        "usage": {"inputTokens": 40, "outputTokens": 25},
    }

    real_client = boto3.client
    monkeypatch.setattr(boto3, "client", lambda svc, *a, **kw: mock_bedrock if svc == "bedrock-runtime" else real_client(svc, *a, **kw))

    s3.put_object(Bucket="raw-test-bucket", Key="uploads/ankit/doc1__notes.txt", Body=b"Contact john@test.com or 555-123-4567 about AWS.")
    res1 = worker.lambda_handler(_sqs_s3_event("raw-test-bucket", "uploads/ankit/doc1__notes.txt"), None)
    assert res1 == {"batchItemFailures": []}
    assert mock_bedrock.converse.call_count == 1
    sent_prompt = mock_bedrock.converse.call_args.kwargs["messages"][0]["content"][0]["text"]
    assert "john@test.com" not in sent_prompt and "[EMAIL_REDACTED]" in sent_prompt
    assert "555-123-4567" not in sent_prompt and "[PHONE_REDACTED]" in sent_prompt

    s3.put_object(Bucket="raw-test-bucket", Key="uploads/ankit/doc2__copy.txt", Body=b"Contact john@test.com or 555-123-4567 about AWS.")
    res2 = worker.lambda_handler(_sqs_s3_event("raw-test-bucket", "uploads/ankit/doc2__copy.txt", "msg-2"), None)
    assert res2 == {"batchItemFailures": []}
    assert mock_bedrock.converse.call_count == 1

    api_res = summary_api.lambda_handler({"queryStringParameters": {"user_id": "ankit", "doc_id": "doc1", "include_full": "true"}}, None)
    assert api_res["statusCode"] == 200
    api_body = json.loads(api_res["body"])
    assert api_body["count"] == 1
    assert api_body["items"][0]["full_output"]["model_used"] == "amazon.nova-micro-v1:0"

    s3.put_object(Bucket="raw-test-bucket", Key="uploads/ankit/bad1__broken.txt", Body=b"\xff\xfe\x00\x81")
    res_bad = worker.lambda_handler(_sqs_s3_event("raw-test-bucket", "uploads/ankit/bad1__broken.txt", "msg-bad"), None)
    assert res_bad == {"batchItemFailures": [{"itemIdentifier": "msg-bad"}]}

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    table.put_item(Item={"PK": f"BUDGET#{today}", "SK": "COUNTER", "estimated_spend_usd": Decimal("1.50")})
    s3.put_object(Bucket="raw-test-bucket", Key="uploads/ankit/doc3__new.txt", Body=b"Brand new unique file after budget cap.")
    res_fuse = worker.lambda_handler(_sqs_s3_event("raw-test-bucket", "uploads/ankit/doc3__new.txt", "msg-fuse"), None)
    assert res_fuse == {"batchItemFailures": []}
    assert mock_bedrock.converse.call_count == 1
