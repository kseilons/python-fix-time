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


def test_ttf_matches_legacy_cache_package_spelling(tmp_path):
    osv = pd.DataFrame([{'vuln_id': 'TEST-1', 'package_name': 'my-package-name', 'fixed_versions': ['1.0'], 'published_at': '2026-01-01T00:00:00Z', 'modified_at': '2026-01-01T00:00:00Z'}])
    result = build_ttf_dataset(osv, {'My__Package.Name': {'1.0': '2026-01-03T00:00:00Z'}}, tmp_path / 'ttf.parquet')
    assert result.loc[0, 'matched_fixed_version'] == '1.0'
    assert result.loc[0, 'ttf_days'] == 2.0
    assert (tmp_path / 'ttf.csv').exists()


@pytest.mark.parametrize('references', [None, 'invalid', [None, {'url': None}, {'url': 42}, {'url': 'https://example.test/CWE-79'}]])
def test_cwe_extraction_tolerates_malformed_references(references):
    data = {'references': references, 'summary': 'CWE-89'}
    expected = ['CWE-79', 'CWE-89'] if isinstance(references, list) else ['CWE-89']
    assert extract_cwes(data) == expected


def test_osv_skips_invalid_package_and_fixed_version_types():
    data = {'id': 'TEST-1', 'affected': [
        {'package': {'name': 123, 'ecosystem': 'PyPI'}},
        {'package': {'name': 'bad', 'ecosystem': 123}},
        {'package': {'name': '   ', 'ecosystem': 'PyPI'}},
        {'package': {'name': 'good', 'ecosystem': 'PyPI'}, 'ranges': [{'events': [{'fixed': 42}, {'fixed': '1.0'}]}]},
    ]}
    records = parse_osv_record(data)
    assert len(records) == 1
    assert records[0]['fixed_versions'] == ['1.0']


def test_interrupted_osv_download_preserves_existing_archive(tmp_path):
    destination = tmp_path / 'osv.zip'
    destination.write_bytes(b'previous archive')
    response = Mock()
    response.headers = {}
    def chunks(**kwargs):
        yield b'incomplete archive'
        raise requests.ConnectionError('interrupted')
    response.iter_content.side_effect = chunks
    with patch('ttf_pipeline.clients.osv_client.requests.get', return_value=response):
        with pytest.raises(requests.ConnectionError):
            download_osv_archive(dest_path=destination)
    assert destination.read_bytes() == b'previous archive'
    assert list(tmp_path.iterdir()) == [destination]
    response.close.assert_called_once()


def test_completed_osv_download_replaces_archive(tmp_path):
    destination = tmp_path / 'osv.zip'
    response = Mock()
    response.headers = {'content-length': '6'}
    response.iter_content.return_value = [b'abc', b'', b'def']
    with patch('ttf_pipeline.clients.osv_client.requests.get', return_value=response):
        assert download_osv_archive(dest_path=destination) == destination
    assert destination.read_bytes() == b'abcdef'
    assert list(tmp_path.iterdir()) == [destination]
    response.close.assert_called_once()


@pytest.mark.parametrize('fixed,releases,expected', [
    (['1.0'], {'1.0.0': '2026-01-01'}, ('1.0.0', '2026-01-01', 1)),
    (['1.0.post1', '1.0'], {'1.0.post1': 'later', '1.0': 'earlier'}, ('1.0', 'earlier', 2)),
])
def test_spark_matches_the_shared_version_selector(fixed, releases, expected):
    from scripts.spark_analytics import match_fix_udf
    assert match_fix_udf(fixed, releases) == expected


@pytest.mark.parametrize('cached', [[], None, 'invalid'])
def test_pypi_refetches_non_object_cache(tmp_path, cached):
    client = PyPIClient(cache_dir=tmp_path, delay=0)
    client._get_cache_path('example').write_text(json.dumps(cached))
    response = Mock(status_code=200)
    response.json.return_value = {'releases': {}}
    with patch.object(client.session, 'get', return_value=response) as get:
        assert client.get_package_json('example') == {'releases': {}}
        get.assert_called_once()


def test_pypi_ignores_invalid_upload_timestamps_without_losing_valid_releases(tmp_path):
    client = PyPIClient(cache_dir=tmp_path)
    client._get_cache_path('example').write_text(json.dumps({'releases': {
        '1.0': [{'upload_time': 123}, {'upload_time': '2026-01-02'}, {'upload_time': '2026-01-01'}],
        '2.0': [{'upload_time': '2026-01-03'}],
        '3.0': None,
    }}))
    assert client.load_cached_releases_map() == {'example': {'1.0': '2026-01-01', '2.0': '2026-01-03'}}
