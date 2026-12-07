import pytest

from clearskies_aws.secrets.cache_storage import ParameterStoreCache


def test_build_path_without_prefix():
    assert "/my/secret" == ParameterStoreCache()._build_path("/my/secret")


def test_build_path_with_prefix():
    assert "/cache/my/secret" == ParameterStoreCache(prefix="/cache")._build_path("/my/secret")


def test_clear_requires_a_prefix():
    with pytest.raises(RuntimeError, match="requires a prefix"):
        ParameterStoreCache(allow_cleanup=True).clear()
