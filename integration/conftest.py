"""
Integration tests against AWS Emulator (https://docs.aws.amazon.com/emulator/latest/userguide/).

These run only when `AWS_ENDPOINT_URL` points at a running emulator; see `integration/README.md`.
"""

import io
import json
import os
import time
import uuid
import zipfile

import boto3
import clearskies
import pytest

EMULATOR_ACCOUNT_ID = "000000000000"


# Forwards every event it receives to a queue, so tests can feed real AWS events to the clearskies contexts.
# SQS records are reported as failed, so Lambda leaves them on the queue for the test to work with, and the
# status code keeps API Gateway, ALB and WebSocket connections happy.
CAPTURE_HANDLER = """
import json, os, boto3

def handler(event, context):
    boto3.client("sqs").send_message(QueueUrl=os.environ["CAPTURE_QUEUE_URL"], MessageBody=json.dumps(event))
    records = event.get("Records", []) if isinstance(event, dict) else []
    failures = [{"itemIdentifier": r["messageId"]} for r in records if r.get("eventSource") == "aws:sqs"]
    return {"batchItemFailures": failures} if failures else {"statusCode": 200, "body": "{}"}
"""


@pytest.fixture(scope="session", autouse=True)
def aws_emulator():
    if not os.environ.get("AWS_ENDPOINT_URL"):
        pytest.skip("AWS_ENDPOINT_URL is not set; start AWS Emulator to run the integration tests")
    account = boto3.client("sts").get_caller_identity()["Account"]
    if account != EMULATOR_ACCOUNT_ID:
        pytest.exit(f"Refusing to run integration tests against AWS account {account}: not the emulator", returncode=1)


@pytest.fixture
def unique():
    """Return a name that is unique per call: emulator state lives as long as the emulator process."""
    return lambda prefix: f"{prefix}-{uuid.uuid4().hex[:8]}"


@pytest.fixture
def run():
    """Run a function inside a clearskies context and return its response data."""

    def run(to_call, classes=(), **kwargs):
        # The tests share model names, and MemoryBackend tables live as long as the process.
        clearskies.backends.MemoryBackend.clear_table_cache()
        context = clearskies.contexts.Context(clearskies.endpoints.Callable(to_call), classes=list(classes), **kwargs)
        status, response, _ = context()
        assert status == 200, response
        return response["data"]

    return run


class CaptureLambda:
    def __init__(self, name: str):
        self.name = name
        iam = boto3.client("iam")
        trust = {
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Principal": {"Service": ["lambda.amazonaws.com", "states.amazonaws.com"]},
                    "Action": "sts:AssumeRole",
                }
            ],
        }
        self.role_arn = iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps(trust))["Role"]["Arn"]
        iam.put_role_policy(
            RoleName=name,
            PolicyName="capture",
            PolicyDocument=json.dumps(
                {
                    "Version": "2012-10-17",
                    "Statement": [{"Effect": "Allow", "Action": ["sqs:*", "lambda:InvokeFunction"], "Resource": "*"}],
                }
            ),
        )

        self.sqs = boto3.client("sqs")
        self.queue_url = self.sqs.create_queue(QueueName=name)["QueueUrl"]

        code = io.BytesIO()
        with zipfile.ZipFile(code, "w") as archive:
            archive.writestr("app.py", CAPTURE_HANDLER)
        lambda_client = boto3.client("lambda")
        self.arn = lambda_client.create_function(
            FunctionName=name,
            Runtime="python3.13",
            Handler="app.handler",
            Role=self.role_arn,
            Code={"ZipFile": code.getvalue()},
            Environment={"Variables": {"CAPTURE_QUEUE_URL": self.queue_url}},
        )["FunctionArn"]
        lambda_client.get_waiter("function_active_v2").wait(FunctionName=name)
        for principal in [
            "apigateway.amazonaws.com",
            "elasticloadbalancing.amazonaws.com",
            "secretsmanager.amazonaws.com",
        ]:
            lambda_client.add_permission(
                FunctionName=name,
                StatementId=principal.split(".")[0],
                Action="lambda:InvokeFunction",
                Principal=principal,
            )

    def next_event(self, match=lambda event: True, timeout: int = 20):
        """Wait for the next event that the Lambda function received and that `match` accepts."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            for message in self.sqs.receive_message(QueueUrl=self.queue_url, WaitTimeSeconds=2).get("Messages", []):
                self.sqs.delete_message(QueueUrl=self.queue_url, ReceiptHandle=message["ReceiptHandle"])
                event = json.loads(message["Body"])
                if match(event):
                    return event
        raise TimeoutError(f"The Lambda function {self.name} received no matching event within {timeout} seconds")


@pytest.fixture(scope="session")
def capture_lambda():
    return CaptureLambda(f"capture-{uuid.uuid4().hex[:8]}")
