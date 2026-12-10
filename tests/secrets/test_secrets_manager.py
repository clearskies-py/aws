from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock

import clearskies
from botocore.exceptions import ClientError

from clearskies_aws.secrets.secrets_manager import SecretsManager


class SecretsManagerTest(unittest.TestCase):
    def setUp(self):
        secretsmanager = SimpleNamespace(get_secret_value=MagicMock(return_value={"SecretString": "sup"}))
        self.boto3 = SimpleNamespace(client=MagicMock(return_value=secretsmanager))
        self.botocore = SimpleNamespace(client=SimpleNamespace(ClientError=Exception))
        self.environment = SimpleNamespace(get=MagicMock(return_value="us-east-1"))

    def test_get(self):
        def test_secrets_manager(secrets_manager: SecretsManager):
            secrets_manager.get("/my/item")
            return secrets_manager

        context = clearskies.contexts.Context(
            clearskies.endpoints.Callable(test_secrets_manager),
            classes=[SecretsManager],
            bindings={"boto3": self.boto3, "environment": self.environment},
        )
        (status_code, response_data, response_headers) = context()

    def run_get(self, secret_string, **kwargs):
        secretsmanager = SimpleNamespace(get_secret_value=MagicMock(return_value={"SecretString": secret_string}))
        boto3 = SimpleNamespace(client=MagicMock(return_value=secretsmanager))
        result = {}

        def test_secrets_manager(secrets_manager: SecretsManager):
            result["value"] = secrets_manager.get("/my/item", **kwargs)
            return {}

        context = clearskies.contexts.Context(
            clearskies.endpoints.Callable(test_secrets_manager),
            classes=[SecretsManager],
            bindings={"boto3": boto3, "environment": self.environment},
        )
        context()
        return result["value"], secretsmanager.get_secret_value

    def test_get_with_secret_bearer_kwargs(self):
        value, get_secret_value = self.run_get("sup", refresh=True, json_path=None, kind="static_secret")
        self.assertEqual(value, "sup")
        get_secret_value.assert_called_once_with(SecretId="/my/item")

    def test_get_json_path(self):
        secret = '{"api_key": "abc", "db": {"credentials": {"password": "hunter2"}}}'
        self.assertEqual(self.run_get(secret, json_path="api_key")[0], "abc")
        self.assertEqual(self.run_get(secret, json_path="db.credentials.password")[0], "hunter2")

    def test_get_json_path_errors(self):
        with self.assertRaises(ValueError):
            self.run_get("not-json", json_path="api_key")
        with self.assertRaises(KeyError):
            self.run_get('{"api_key": "abc"}', json_path="missing")

    def test_get_silent_if_not_found(self):
        error = ClientError({"Error": {"Code": "ResourceNotFoundException"}}, "GetSecretValue")
        secretsmanager = SimpleNamespace(get_secret_value=MagicMock(side_effect=error))
        boto3 = SimpleNamespace(client=MagicMock(return_value=secretsmanager))
        result = {}

        def test_secrets_manager(secrets_manager: SecretsManager):
            result["value"] = secrets_manager.get("/my/item", silent_if_not_found=True, json_path="api_key")
            return {}

        context = clearskies.contexts.Context(
            clearskies.endpoints.Callable(test_secrets_manager),
            classes=[SecretsManager],
            bindings={"boto3": boto3, "environment": self.environment},
        )
        context()
        self.assertIsNone(result["value"])

    def test_create_uses_name(self):
        secretsmanager = SimpleNamespace(create_secret=MagicMock(return_value={"ARN": "arn:aws:secretsmanager:x"}))
        boto3 = SimpleNamespace(client=MagicMock(return_value=secretsmanager))

        def create(secrets_manager: SecretsManager):
            return secrets_manager.create("my-app/password", "sup")

        context = clearskies.contexts.Context(
            clearskies.endpoints.Callable(create),
            classes=[SecretsManager],
            bindings={"boto3": boto3, "environment": self.environment},
        )
        context()
        secretsmanager.create_secret.assert_called_once_with(Name="my-app/password", SecretString="sup")

    def run_upsert(self, missing=False, **kwargs):
        not_found = ClientError({"Error": {"Code": "ResourceNotFoundException"}}, "PutSecretValue")
        side_effect = not_found if missing else None
        secretsmanager = SimpleNamespace(
            put_secret_value=MagicMock(return_value={"ARN": "arn"}, side_effect=side_effect),
            update_secret=MagicMock(return_value={"ARN": "arn"}, side_effect=side_effect),
            create_secret=MagicMock(return_value={"ARN": "arn"}),
        )
        boto3 = SimpleNamespace(client=MagicMock(return_value=secretsmanager))

        def test_secrets_manager(secrets_manager: SecretsManager):
            secrets_manager.upsert("/my/item", "sup", **kwargs)
            return {}

        context = clearskies.contexts.Context(
            clearskies.endpoints.Callable(test_secrets_manager),
            classes=[SecretsManager],
            bindings={"boto3": boto3, "environment": self.environment},
        )
        context()
        return secretsmanager

    def test_upsert_keeps_the_current_key(self):
        secretsmanager = self.run_upsert()
        secretsmanager.put_secret_value.assert_called_once_with(SecretId="/my/item", SecretString="sup")
        secretsmanager.update_secret.assert_not_called()

    def test_upsert_with_a_kms_key(self):
        secretsmanager = self.run_upsert(kms_key_id="alias/example")
        secretsmanager.update_secret.assert_called_once_with(
            SecretId="/my/item", SecretString="sup", KmsKeyId="alias/example"
        )
        secretsmanager.put_secret_value.assert_not_called()

    def test_upsert_creates_a_missing_secret(self):
        secretsmanager = self.run_upsert(missing=True)
        secretsmanager.create_secret.assert_called_once_with(Name="/my/item", SecretString="sup")

    def test_upsert_creates_a_missing_secret_with_a_kms_key(self):
        secretsmanager = self.run_upsert(missing=True, kms_key_id="alias/example")
        secretsmanager.create_secret.assert_called_once_with(
            Name="/my/item", SecretString="sup", KmsKeyId="alias/example"
        )

    def test_upsert_raises_other_errors(self):
        secretsmanager = SimpleNamespace(
            put_secret_value=MagicMock(side_effect=ClientError({"Error": {"Code": "AccessDenied"}}, "PutSecretValue")),
            create_secret=MagicMock(),
        )
        boto3 = SimpleNamespace(client=MagicMock(return_value=secretsmanager))

        def test_secrets_manager(secrets_manager: SecretsManager):
            secrets_manager.upsert("/my/item", "sup")
            return {}

        context = clearskies.contexts.Context(
            clearskies.endpoints.Callable(test_secrets_manager),
            classes=[SecretsManager],
            bindings={"boto3": boto3, "environment": self.environment},
        )
        with self.assertRaises(ClientError):
            context()
        secretsmanager.create_secret.assert_not_called()
