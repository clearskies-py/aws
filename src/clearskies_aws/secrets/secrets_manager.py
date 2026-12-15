from __future__ import annotations

from typing import Any

from botocore.exceptions import ClientError
from clearskies.exceptions.not_found import NotFound
from clearskies.functional.json import get_nested_attribute
from types_boto3_secretsmanager import SecretsManagerClient
from types_boto3_secretsmanager.type_defs import SecretListEntryTypeDef

from clearskies_aws.secrets import secrets


class SecretsManager(secrets.Secrets[SecretsManagerClient]):
    """
    Backend for managing secrets using AWS Secrets Manager.

    This class provides integration with AWS Secrets Manager, allowing you to store,
    retrieve, update, and delete secrets. It supports versioning and KMS encryption.

    ### Example Usage

    ```python
    from clearskies_aws.secrets import SecretsManager

    secrets = SecretsManager()

    # Create a new secret
    secrets.create("my-app/database-password", "super-secret-password")

    # Get a secret
    password = secrets.get("my-app/database-password")

    # Update a secret
    secrets.update("my-app/database-password", "new-password")

    # Delete a secret
    secrets.delete("my-app/database-password")
    ```
    """

    secrets_manager: SecretsManagerClient

    def __init__(self):
        """Initialize the Secrets Manager backend."""
        super().__init__()

    @property
    def boto3_client(self) -> SecretsManagerClient:
        """
        The boto3 Secrets Manager client.

        Creates a new client if one doesn't exist yet, using the AWS_REGION environment variable.
        """
        if hasattr(self, "secrets_manager"):
            return self.secrets_manager
        self.secrets_manager = self.boto3.client(
            "secretsmanager",
            region_name=self.environment.get("AWS_REGION"),
        )
        return self.secrets_manager

    def create(self, secret_id: str, value: Any, kms_key_id: str | None = None) -> bool:  # ty:ignore[lost-keyword-for-regular-parameter]
        """
        Create a new secret in Secrets Manager.

        Creates a new secret with the given ID and value. Optionally encrypts the secret
        with a custom KMS key. Returns True if the secret was created successfully.
        """
        calling_parameters = {
            "Name": secret_id,
            "SecretString": value,
            "KmsKeyId": kms_key_id,
        }
        calling_parameters = {key: value for (key, value) in calling_parameters.items() if value}
        result = self.boto3_client.create_secret(**calling_parameters)  # ty:ignore[invalid-argument-type]
        return bool(result.get("ARN"))

    def get(
        self,
        secret_id: str,
        version_id: str | None = None,
        version_stage: str | None = None,
        silent_if_not_found: bool = False,
        refresh: bool = False,
        json_path: str | None = None,
        kind: str | None = None,
    ) -> Any:  # ty:ignore[incompatible-method-override]
        """
        Retrieve a secret value from Secrets Manager.

        Returns the secret value for the given ID. Optionally retrieves a specific version
        by version_id or version_stage. If silent_if_not_found is True, returns None when
        the secret is not found instead of raising NotFound.

        If json_path is provided, the secret is parsed as JSON and the attribute at the given
        dot-notation path is returned. `refresh` and `kind` are accepted for compatibility with
        the base `get()` signature (e.g. as called by `SecretBearer`) and are ignored: values
        are never cached and Secrets Manager has no secret kinds.
        """
        calling_parameters = {"SecretId": secret_id}

        # Only add optional parameters if they are not None
        if version_id:
            calling_parameters["VersionId"] = version_id
        if version_stage:
            calling_parameters["VersionStage"] = version_stage

        try:
            result = self.boto3_client.get_secret_value(**calling_parameters)
        except ClientError as e:
            error = e.response.get("Error", {})
            if error.get("Code") == "ResourceNotFoundException":
                if silent_if_not_found:
                    return None
                raise NotFound(
                    f"Could not find secret '{secret_id}' with version '{version_id}' and stage '{version_stage}'"
                )
            raise e
        value = result.get("SecretString") or result.get("SecretBinary")
        if json_path:
            return get_nested_attribute(value, json_path)  # ty:ignore[invalid-argument-type]
        return value

    def list_secrets(self, path: str) -> list[SecretListEntryTypeDef]:  # type: ignore[override]
        """
        List secrets matching the given path filter.

        Returns a list of secret metadata entries that match the path filter.
        """
        results = self.boto3_client.list_secrets(
            Filters=[
                {
                    "Key": "name",
                    "Values": [path],
                },
            ],
        )
        return results["SecretList"]

    def update(self, secret_id: str, value: str, kms_key_id: str | None = None) -> bool:  # ty:ignore[incompatible-method-override]
        """
        Update an existing secret's value.

        Updates the secret with the given ID to the new value. Optionally re-encrypts
        with a different KMS key. Returns True if the update was successful.
        """
        calling_parameters = {
            "SecretId": secret_id,
            "SecretString": value,
        }
        if kms_key_id:
            # If no KMS key is provided, we should not include it in the parameters
            calling_parameters["KmsKeyId"] = kms_key_id

        result = self.boto3_client.update_secret(**calling_parameters)
        return bool(result.get("ARN"))

    def upsert(self, secret_id: str, value: str, kms_key_id: str | None = None) -> bool:  # ty:ignore[incompatible-method-override]
        """
        Create or update a secret value.

        Creates the secret if it doesn't exist yet, otherwise adds a new version with the given value.
        Returns True if the operation was successful.

        Without `kms_key_id`, an existing secret keeps its current KMS key and a new secret gets the default
        `aws/secretsmanager` key. With `kms_key_id`, an existing secret is updated through update(), because
        PutSecretValue can't change the key.
        """
        try:
            if kms_key_id:
                return self.update(secret_id, value, kms_key_id)
            result = self.boto3_client.put_secret_value(SecretId=secret_id, SecretString=value)
            return bool(result.get("ARN"))
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") != "ResourceNotFoundException":
                raise
            return self.create(secret_id, value, kms_key_id)

    def delete(self, secret_id: str, force_delete: bool = False) -> bool:  # ty:ignore[lost-keyword-for-regular-parameter]
        """
        Delete a secret from Secrets Manager.

        If force_delete is True, the secret is deleted immediately without recovery window.
        Otherwise, the secret is scheduled for deletion with a 7-day recovery window.
        Returns True if the secret was deleted, False if it didn't exist.
        """
        try:
            if force_delete:
                self.boto3_client.delete_secret(SecretId=secret_id, ForceDeleteWithoutRecovery=True)
            else:
                self.boto3_client.delete_secret(SecretId=secret_id)
            return True
        except ClientError as e:
            error = e.response.get("Error", {})
            if error.get("Code") == "ResourceNotFoundException":
                return False
            raise e

    def list_sub_folders(self, path: str, value: str) -> list[str]:  # ty:ignore[incompatible-method-override]
        """
        List sub-folders at the given path.

        This operation is not supported by Secrets Manager.
        """
        raise NotImplementedError("Secrets Manager doesn't support list_sub_folders.")
