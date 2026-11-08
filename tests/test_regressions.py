from unittest.mock import Mock, patch
import json

import pandas as pd
import pytest
import requests

from ttf_pipeline.parsers.version_matcher import select_best_fixed_version
from ttf_pipeline.parsers.osv_parser import parse_osv_record, extract_cwes
from ttf_pipeline.clients.pypi_client import PyPIClient
from ttf_pipeline.clients.osv_client import download_osv_archive
from ttf_pipeline.pipeline.ttf_builder import build_ttf_dataset


def test_fixed_version_without_timestamp_does_not_hide_dated_release():
    assert select_best_fixed_version(['1.0', '2.0'], {'1.0': None, '2.0': '2026-01-02'}) == ('2.0', '2026-01-02')
    assert select_best_fixed_version(['1.0'], {'1.0': ''}) == (None, None)


@pytest.mark.parametrize('fixed,releases,expected', [
    (['1.0'], {'1.0.0': 'date'}, '1.0.0'),
    (['v1.0'], {'1.0': 'date'}, '1.0'),
    (['2.0', '1.0'], {'2.0': 'later', '1.0.0': 'earlier'}, '1.0.0'),
    (['1.0RC1'], {'1.0rc1': 'date'}, '1.0rc1'),
    (['release-final'], {'RELEASE-FINAL': 'date'}, 'RELEASE-FINAL'),
])
def test_equivalent_version_spellings(fixed, releases, expected):
    assert select_best_fixed_version(fixed, releases) == (expected, releases[expected])


def test_osv_normalizes_package_separators():
    data = {'id': 'TEST-1', 'affected': [{'package': {'name': ' My__Package.Name ', 'ecosystem': 'PyPI'}}]}
    assert parse_osv_record(data)[0]['package_name'] == 'my-package-name'


def test_pypi_cache_uses_canonical_package_name(tmp_path):
    client = PyPIClient(cache_dir=tmp_path)
    assert client._get_cache_path('My__Package.Name') == client._get_cache_path('my-package-name')
    (tmp_path / 'My__Package.Name.json').write_text(json.dumps({'releases': {'1.0': [{'upload_time': '2026-01-01'}]}}))
    assert client.load_cached_releases_map() == {'my-package-name': {'1.0': '2026-01-01'}}
    assert client._get_cache_path('../package').parent == tmp_path
