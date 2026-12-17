"""
Integration tests against AWS Emulator (https://docs.aws.amazon.com/emulator/latest/userguide/).

These run only when `AWS_ENDPOINT_URL` points at a running emulator; see `integration/README.md`.
"""

import os

import boto3
import pytest

EMULATOR_ACCOUNT_ID = "000000000000"


@pytest.fixture(scope="session", autouse=True)
def aws_emulator():
    if not os.environ.get("AWS_ENDPOINT_URL"):
        pytest.skip("AWS_ENDPOINT_URL is not set; start AWS Emulator to run the integration tests")
    account = boto3.client("sts").get_caller_identity()["Account"]
    if account != EMULATOR_ACCOUNT_ID:
        pytest.exit(f"Refusing to run integration tests against AWS account {account}: not the emulator", returncode=1)
