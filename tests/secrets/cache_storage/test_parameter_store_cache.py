from __future__ import annotations

import unittest
from unittest.mock import MagicMock

from clearskies_aws.secrets.cache_storage import ParameterStoreCache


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

    def test_build_path(self):
        self.assertEqual("/cache/my/secret", ParameterStoreCache(prefix="/cache")._build_path("/my/secret"))
        self.assertEqual("/cache/my/secret", ParameterStoreCache(prefix="/cache/")._build_path("my/secret"))

    def test_prefix_is_required(self):
        with self.assertRaises(TypeError):
            ParameterStoreCache()  # ty: ignore[missing-argument]

    def test_prefix_must_be_below_the_root(self):
        for prefix in ["", "/", "//", "cache"]:
            with self.subTest(prefix=prefix), self.assertRaisesRegex(ValueError, "below the root"):
                ParameterStoreCache(prefix=prefix, allow_cleanup=True)

    def test_clear_only_deletes_below_the_prefix(self):
        cache, parameter_store = self.make_cache(allow_cleanup=True)
        parameter_store.list_by_path.return_value = ["/cache/a", "/cache/b"]
        cache.clear()
        parameter_store.list_by_path.assert_called_once_with("/cache", recursive=True)
        parameter_store.delete_many.assert_called_once_with(["/cache/a", "/cache/b"])
