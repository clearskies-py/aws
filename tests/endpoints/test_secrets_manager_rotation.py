import json
from unittest.mock import MagicMock

import clearskies
import pytest
from botocore.exceptions import ClientError

import clearskies_aws


class DatabaseCredentials(clearskies.Schema):
    username = clearskies.columns.String(validators=[clearskies.validators.Required()])
    password = clearskies.columns.String(validators=[clearskies.validators.Required()])


def test_create_secret_with_schema():
    secretsmanager = MagicMock()
    secretsmanager.describe_secret.return_value = {
        "RotationEnabled": True,
        "VersionIdsToStages": {"token-1": ["AWSPENDING"], "version-0": ["AWSCURRENT"]},
    }

    def get_secret_value(**kwargs):
        if kwargs.get("VersionStage") == "AWSPENDING":
            raise ClientError({"Error": {"Code": "ResourceNotFoundException"}}, "GetSecretValue")
        return {"SecretString": json.dumps({"username": "alice", "password": "old"})}

    secretsmanager.get_secret_value.side_effect = get_secret_value
    boto3 = MagicMock()
    boto3.client.return_value = secretsmanager

    def create_secret(current_secret_data):
        return {**current_secret_data, "password": "new"}

    context = clearskies_aws.contexts.LambdaInvoke(
        clearskies_aws.endpoints.SecretsManagerRotation(
            create_secret=create_secret,
            schema=DatabaseCredentials,
        ),
        bindings={"boto3": boto3},
    )
    context({"SecretId": "my-secret", "ClientRequestToken": "token-1", "Step": "createSecret"}, {})

    secretsmanager.put_secret_value.assert_called_once_with(
        SecretId="my-secret",
        SecretString=json.dumps({"username": "alice", "password": "new"}),
        ClientRequestToken="token-1",
        VersionStages=["AWSPENDING"],
    )


def test_create_secret_is_required():
    with pytest.raises(KeyError, match="createSecret"):
        clearskies_aws.endpoints.SecretsManagerRotation()
