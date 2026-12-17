from __future__ import annotations

import unittest
from unittest.mock import MagicMock

from botocore.exceptions import (
    ClientError,
    EndpointConnectionError,
    NoCredentialsError,
    NoRegionError,
    ProxyConnectionError,
    ReadTimeoutError,
    SSLError,
)

from clearskies_aws.secrets.cache_storage import ParameterStoreCache

TOO_MANY_UPDATES = ClientError({"Error": {"Code": "TooManyUpdates", "Message": "busy"}}, "PutParameter")


class ParameterStoreCacheTest(unittest.TestCase):
    def make_cache(self, **kwargs) -> tuple[ParameterStoreCache, MagicMock]:
        cache = ParameterStoreCache(prefix="/cache", **kwargs)
        parameter_store = MagicMock()
        cache.parameter_store = parameter_store
        return cache, parameter_store

    def test_set_uses_the_default_key(self):
        cache, parameter_store = self.make_cache()
        cache.set("/my/item", "sup")
        parameter_store.update.assert_called_once_with("/cache/my/item", "sup", None)

    def test_set_with_a_kms_key(self):
        cache, parameter_store = self.make_cache(kms_key_id="alias/example")
        cache.set("/my/item", "sup")
        parameter_store.update.assert_called_once_with("/cache/my/item", "sup", "alias/example")

    def test_failed_set_raises_by_default(self):
        cache, parameter_store = self.make_cache()
        parameter_store.update.side_effect = TOO_MANY_UPDATES
        with self.assertRaises(ClientError):
            cache.set("/my/item", "sup")

    def test_best_effort_logs_a_failed_set(self):
        cache, parameter_store = self.make_cache(best_effort=True)
        for error in (
            TOO_MANY_UPDATES,
            ClientError({"Error": {"Code": "Unknown"}, "ResponseMetadata": {"HTTPStatusCode": 503}}, "PutParameter"),
            EndpointConnectionError(endpoint_url="https://ssm.example.com"),
            ReadTimeoutError(endpoint_url="https://ssm.example.com"),
        ):
            parameter_store.update.side_effect = error
            with self.assertLogs("clearskies_aws.secrets.cache_storage.parameter_store_cache", "WARNING") as logs:
                cache.set("/my/item", "sup")
            self.assertIn("/cache/my/item", logs.output[0])
            parameter_store.delete.assert_called_with("/cache/my/item")

    def test_best_effort_logs_an_error_when_the_stale_entry_cannot_be_deleted(self):
        cache, parameter_store = self.make_cache(best_effort=True)
        parameter_store.update.side_effect = TOO_MANY_UPDATES
        parameter_store.delete.side_effect = TOO_MANY_UPDATES
        with self.assertLogs("clearskies_aws.secrets.cache_storage.parameter_store_cache", "WARNING") as logs:
            cache.set("/my/item", "sup")
        self.assertTrue(logs.output[1].startswith("ERROR:"))
        self.assertIn("stale", logs.output[1])

    def test_best_effort_raises_when_the_stale_entry_cannot_be_deleted_for_a_setup_error(self):
        cache, parameter_store = self.make_cache(best_effort=True)
        parameter_store.update.side_effect = TOO_MANY_UPDATES
        parameter_store.delete.side_effect = ClientError(
            {"Error": {"Code": "AccessDeniedException"}}, "DeleteParameter"
        )
        with self.assertRaises(ClientError) as raised:
            cache.set("/my/item", "sup")
        self.assertEqual(raised.exception.response["Error"]["Code"], "AccessDeniedException")

    def test_failed_get_raises_by_default(self):
        cache, parameter_store = self.make_cache()
        parameter_store.get.side_effect = TOO_MANY_UPDATES
        with self.assertRaises(ClientError):
            cache.get("/my/item")

    def test_best_effort_treats_a_failed_get_as_a_miss(self):
        cache, parameter_store = self.make_cache(best_effort=True)
        parameter_store.get.side_effect = EndpointConnectionError(endpoint_url="https://ssm.example.com")
        with self.assertLogs("clearskies_aws.secrets.cache_storage.parameter_store_cache", "WARNING") as logs:
            self.assertIsNone(cache.get("/my/item"))
        self.assertIn("/cache/my/item", logs.output[0])

    def test_best_effort_does_not_hide_other_errors(self):
        cache, parameter_store = self.make_cache(best_effort=True)
        access_denied = ClientError({"Error": {"Code": "AccessDeniedException"}}, "PutParameter")
        kms_denied = ClientError({"Error": {"Code": "KMSAccessDeniedException"}}, "GetParameter")
        for error in (
            access_denied,
            kms_denied,
            NoCredentialsError(),
            NoRegionError(),
            ProxyConnectionError(proxy_url="http://proxy.example.com"),
            SSLError(endpoint_url="https://ssm.example.com", error="bad certificate"),
            TypeError("bug"),
        ):
            parameter_store.update.side_effect = error
            parameter_store.get.side_effect = error
            with self.assertRaises(type(error)):
                cache.set("/my/item", "sup")
            with self.assertRaises(type(error)):
                cache.get("/my/item")
