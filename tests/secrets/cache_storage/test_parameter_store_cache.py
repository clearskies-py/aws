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
