import pytest

from anibridge_mappings.sources.base import CachedMetadataSource


@pytest.fixture(autouse=True)
def isolate_metadata_cache(monkeypatch, tmp_path):
    monkeypatch.setattr(CachedMetadataSource, "DATA_DIR", tmp_path)
