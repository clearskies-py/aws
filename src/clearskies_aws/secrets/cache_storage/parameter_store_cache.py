"""
AWS Parameter Store implementation of SecretCache.

This module provides a cache storage backend using AWS Systems Manager Parameter Store.
"""

from __future__ import annotations

from clearskies.configs import Boolean, String
from clearskies.decorators import parameters_to_properties
from clearskies.di.inject import ByClass
from clearskies.secrets.cache_storage import SecretCache

from clearskies_aws.secrets import parameter_store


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

    parameter_store = ByClass(parameter_store.ParameterStore)

    prefix = String(required=True)
    allow_cleanup = Boolean(default=False)
    kms_key_id = String(default=None)

    @parameters_to_properties
    def __init__(self, prefix: str, allow_cleanup: bool = False, kms_key_id: str | None = None) -> None:
        """
        Initialize the Parameter Store cache.

        The prefix is prepended to all secret paths when storing in Parameter Store, which keeps cached secrets
        apart from other parameters. It is required and must be a path below the root, such as `/cache/secrets`:
        without one, `set()` would overwrite parameters at the same path as the secret, and `clear()` would delete
        every parameter in the region.
        The cached values are encrypted with the KMS key `kms_key_id` (a key ID, ARN or alias), or with the
        account's default key for SSM (`aws/ssm`) when it is not set. Changing `kms_key_id` re-encrypts each cached
        value with the new key the next time it is written.
        """
        super().__init__()
        self.finalize_and_validate_configuration()
        if not self.prefix.startswith("/") or not self.prefix.strip("/"):
            raise ValueError(
                f"ParameterStoreCache needs a prefix below the root, such as '/cache/secrets', but got '{self.prefix}'."
            )

    def _build_path(self, path: str) -> str:
        """
        Build the full parameter path by prepending the prefix.

        The path is sanitized by the underlying ParameterStore.
        """
        return f"{self.prefix.rstrip('/')}/{path.lstrip('/')}"

    def get(self, path: str) -> str | None:
        """
        Retrieve a cached secret value from Parameter Store.

        Returns the cached secret value for the given path, or None if not found.
        """
        ssm_name = self._build_path(path)
        return self.parameter_store.get(ssm_name, silent_if_not_found=True)

    def set(self, path: str, value: str, ttl: int | None = None) -> None:
        """
        Store a secret value in Parameter Store.

        Stores the secret value as a SecureString parameter. Note that Parameter Store
        does not natively support TTL, so the ttl parameter is ignored. Consider using
        a cleanup process or Lambda function to remove stale cached secrets.
        """
        ssm_name = self._build_path(path)
        self.parameter_store.update(ssm_name, value, self.kms_key_id)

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
