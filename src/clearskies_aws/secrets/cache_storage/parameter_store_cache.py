"""
AWS Parameter Store implementation of SecretCache.

This module provides a cache storage backend using AWS Systems Manager Parameter Store.
"""

from __future__ import annotations

import logging

from botocore.exceptions import BotoCoreError, ClientError, HTTPClientError, ProxyConnectionError, SSLError
from botocore.exceptions import ConnectionError as BotoConnectionError
from clearskies.configs import Boolean, String
from clearskies.decorators import parameters_to_properties
from clearskies.di.inject import ByClass
from clearskies.secrets.cache_storage import SecretCache

from clearskies_aws.di import inject
from clearskies_aws.secrets import parameter_store

logger = logging.getLogger(__name__)

# Errors that go away on their own; setup errors such as AccessDeniedException or KMS errors are not listed.
TRANSIENT_ERROR_CODES = {
    "TooManyUpdates",
    "ThrottlingException",
    "InternalServerError",
    "ServiceUnavailable",
    "RequestTimeout",
    "RequestTimeoutException",
}


class ParameterStoreCache(SecretCache):
    """
    Cache storage backend using AWS Systems Manager Parameter Store.

    This class implements the SecretCache interface to store cached secrets in AWS
    Parameter Store. Paths are automatically sanitized by the underlying ParameterStore
    to comply with SSM parameter naming requirements.

    ### Example Usage

    ```python
    from clearskies.secrets import Akeyless
    from clearskies_aws.secrets.secrets_cache import ParameterStoreCache

    cache = ParameterStoreCache(prefix="/cache/secrets")
    akeyless = Akeyless(
        access_id="p-xxx",
        access_type="aws_iam",
        cache_storage=cache,
    )

    # First call fetches from Akeyless and caches in Parameter Store
    secret = akeyless.get("/path/to/secret")

    # Subsequent calls return from Parameter Store cache
    secret = akeyless.get("/path/to/secret")

    # Force refresh bypasses cache
    secret = akeyless.get("/path/to/secret", refresh=True)
    ```
    """

    boto3 = inject.Boto3()

    parameter_store = ByClass(parameter_store.ParameterStore)

    prefix = String(default=None)
    allow_cleanup = Boolean(default=False)
    kms_key_id = String(default=None)
    best_effort = Boolean(default=False)

    @parameters_to_properties
    def __init__(
        self,
        prefix: str | None = None,
        allow_cleanup: bool = False,
        kms_key_id: str | None = None,
        best_effort: bool = False,
    ) -> None:
        """
        Initialize the Parameter Store cache.

        The prefix is prepended to all secret paths when storing in Parameter Store.
        This helps organize cached secrets and avoid conflicts with other parameters.
        The cached values are encrypted with the KMS key `kms_key_id` (a key ID, ARN or alias), or with the
        account's default key for SSM (`aws/ssm`) when it is not set. Changing `kms_key_id` re-encrypts each cached
        value with the new key the next time it is written.

        With `best_effort=True`, a temporary failure (`TooManyUpdates` when concurrent requests write the same
        parameter, throttling, a 5xx response from SSM, or a connection error or timeout) is logged as a warning instead
        of failing the request. A failed cache write is skipped and the old cache entry is deleted, so no stale value
        is left behind; a failed cache read is treated as a cache miss, so the secret is fetched from its source.
        Setup errors such as missing IAM or KMS rights, missing credentials or region, proxy or TLS errors, and any
        unrecognised error, still raise so the misconfiguration is noticed.

        Best-effort mode needs `ssm:DeleteParameter` to drop the old entry; without it a temporary write failure
        raises `AccessDeniedException`. Each SSM call is retried up to 10 times first, so while SSM throttles, one
        request can wait several seconds for the failed read, write and delete.
        """
        super().__init__()
        self.finalize_and_validate_configuration()

    def _is_skippable(self, error: ClientError | BotoCoreError) -> bool:
        """Return whether best-effort mode may log the error instead of raising it."""
        if not self.best_effort:
            return False
        if isinstance(error, BotoCoreError):
            # Only network failures and timeouts; NoCredentialsError, NoRegionError, proxy and TLS errors are setup errors.
            if isinstance(error, (ProxyConnectionError, SSLError)):
                return False
            return isinstance(error, (BotoConnectionError, HTTPClientError))
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
        return error.response.get("Error", {}).get("Code") in TRANSIENT_ERROR_CODES or status >= 500

    def _build_path(self, path: str) -> str:
        """
        Build the full parameter path by prepending the prefix.

        The path is sanitized by the underlying ParameterStore.
        """
        return f"{self.prefix}/{path.lstrip('/')}"

    def get(self, path: str) -> str | None:
        """
        Retrieve a cached secret value from Parameter Store.

        Returns the cached secret value for the given path, or None if not found.
        """
        ssm_name = self._build_path(path)
        try:
            return self.parameter_store.get(ssm_name, silent_if_not_found=True)
        except (ClientError, BotoCoreError) as e:
            if not self._is_skippable(e):
                raise
            logger.warning(f"Could not read '{ssm_name}' from the Parameter Store cache: {e}")
            return None

    def set(self, path: str, value: str, ttl: int | None = None) -> None:
        """
        Store a secret value in Parameter Store.

        Stores the secret value as a SecureString parameter. Note that Parameter Store
        does not natively support TTL, so the ttl parameter is ignored. Consider using
        a cleanup process or Lambda function to remove stale cached secrets.
        """
        ssm_name = self._build_path(path)
        try:
            self.parameter_store.update(ssm_name, value, self.kms_key_id)
        except (ClientError, BotoCoreError) as e:
            if not self._is_skippable(e):
                raise
            logger.warning(f"Could not cache '{ssm_name}' in Parameter Store: {e}")
            # The cache may still hold an older value (after an update or refresh) and SSM has no TTL: drop it.
            try:
                self.parameter_store.delete(ssm_name)
            except (ClientError, BotoCoreError) as delete_error:
                if not self._is_skippable(delete_error):
                    raise
                logger.error(f"Parameter Store cache '{ssm_name}' may hold a stale value: {delete_error}")

    def delete(self, path: str) -> None:
        """
        Remove a secret from the Parameter Store cache.

        Deletes the parameter at the given path. Does nothing if the parameter
        doesn't exist.
        """
        ssm_name = self._build_path(path)
        self.parameter_store.delete(ssm_name)

    def clear(self) -> None:
        """
        Remove all cached secrets from Parameter Store under the configured prefix.

        This method deletes all parameters under the cache prefix. Use with caution
        in production environments.
        """
        if not self.allow_cleanup:
            raise RuntimeError(
                "Clearing the Parameter Store cache is not allowed. Set allow_cleanup=True to enable this operation."
            )
        names = self.parameter_store.list_by_path(self.prefix, recursive=True)
        if names:
            self.parameter_store.delete_many(names)
