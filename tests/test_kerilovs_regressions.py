from unittest.mock import Mock, patch
import json

import pandas as pd
import pytest

from ttf_pipeline.clients.pypi_client import PyPIClient
from ttf_pipeline.parsers.osv_parser import parse_osv_record, parse_osv_directory
from ttf_pipeline.pipeline.ttf_builder import build_ttf_dataset


def osv_record(**extra):
    return {'id': 'TEST-1', 'affected': [{'package': {'name': 'example', 'ecosystem': 'PyPI'}}], **extra}


def test_withdrawn_advisory_is_not_included_in_dataset():
    assert parse_osv_record(osv_record(withdrawn='2026-01-01T00:00:00Z')) == []
    assert len(parse_osv_record(osv_record())) == 1


def test_git_commit_hash_is_not_used_as_pypi_fixed_version():
    record = osv_record()
    record['affected'][0]['ranges'] = [
        {'type': 'GIT', 'events': [{'fixed': 'a' * 40}]},
        {'type': 'ECOSYSTEM', 'events': [{'fixed': '1.2'}]},
        {'type': 'SEMVER', 'events': [{'fixed': '2.0.0'}]},
    ]
    assert parse_osv_record(record)[0]['fixed_versions'] == ['1.2', '2.0.0']


def test_empty_osv_directory_preserves_dataframe_schema(tmp_path):
    frame = parse_osv_directory(tmp_path)
    assert frame.empty
    assert list(frame.columns) == ['vuln_id', 'package_name', 'published_at', 'modified_at', 'cwes', 'cvss_score', 'cvss_vector', 'fixed_versions']


def test_missing_osv_source_is_reported(tmp_path):
    with pytest.raises(FileNotFoundError):
        parse_osv_directory(tmp_path / 'missing')


def test_osv_source_must_be_a_directory(tmp_path):
    source = tmp_path / 'file.json'
    source.write_text('{}')
    with pytest.raises(NotADirectoryError):
        parse_osv_directory(source)


def test_empty_ttf_input_writes_readable_empty_outputs(tmp_path):
    output = tmp_path / 'empty.parquet'
    result = build_ttf_dataset(pd.DataFrame(), {}, output)
    assert result.empty
    assert {'vuln_id', 'package_name', 'ttf_days', 'matched_fixed_version'} <= set(result.columns)
    assert pd.read_parquet(output).empty
    assert pd.read_csv(output.with_suffix('.csv')).empty


@pytest.mark.parametrize('fixed,expected', [(None, None), (float('nan'), None), (pd.NA, None), ('1.0', '1.0'), (['1.0'], '1.0'), (pd.Series(['1.0']).to_numpy(), '1.0')])
def test_ttf_accepts_nullable_fixed_versions(tmp_path, fixed, expected):
    source = pd.DataFrame([{'vuln_id': 'TEST-1', 'package_name': 'example', 'published_at': '2026-01-01', 'modified_at': '2026-01-01', 'fixed_versions': fixed}])
    result = build_ttf_dataset(source, {'example': {'1.0': '2026-01-03'}}, tmp_path / 'ttf.parquet')
    if expected is None:
        assert pd.isna(result.loc[0, 'matched_fixed_version'])
    else:
        assert result.loc[0, 'matched_fixed_version'] == expected
        assert result.loc[0, 'ttf_days'] == 2.0


def test_alias_cache_files_do_not_overwrite_each_other(tmp_path):
    (tmp_path / 'my-package.json').write_text(json.dumps({'releases': {'1.0': [{'upload_time': '2026-01-01'}]}}))
    (tmp_path / 'my_package.json').write_text(json.dumps({'releases': {'2.0': [{'upload_time': '2026-01-02'}]}}))
    client = PyPIClient(cache_dir=tmp_path)
    assert client.load_cached_releases_map() == {'my-package': {'1.0': '2026-01-01', '2.0': '2026-01-02'}}


@pytest.mark.parametrize('status', [200, 404, 503])
def test_pypi_closes_http_response_on_each_outcome(tmp_path, status):
    client = PyPIClient(cache_dir=tmp_path, delay=0, max_retries=1)
    response = Mock(status_code=status)
    response.json.return_value = {'releases': {}}
    with patch.object(client.session, 'get', return_value=response), patch('ttf_pipeline.clients.pypi_client.time.sleep'):
        client.get_package_json('example')
    response.close.assert_called_once()


def test_pypi_chooses_earliest_upload_across_timezones(tmp_path):
    client = PyPIClient(cache_dir=tmp_path)
    early = '2026-01-01T00:30:00+02:00'
    later = '2025-12-31T23:00:00Z'
    client._get_cache_path('example').write_text(json.dumps({'releases': {'1.0': [{'upload_time_iso_8601': later}, {'upload_time_iso_8601': early}]}}))
    assert client.load_cached_releases_map()['example']['1.0'] == early


def test_failed_cache_write_preserves_previous_file(tmp_path):
    client = PyPIClient(cache_dir=tmp_path, delay=0)
    destination = client._get_cache_path('example')
    destination.write_text('previous invalid cache')
    response = Mock(status_code=200)
    response.json.return_value = {'releases': {}}
    def partial_write(data, output):
        output.write('partial')
        raise OSError('disk full')
    with patch.object(client.session, 'get', return_value=response), patch('ttf_pipeline.clients.pypi_client.json.dump', side_effect=partial_write):
        with pytest.raises(OSError, match='disk full'):
            client.get_package_json('example')
    assert destination.read_text() == 'previous invalid cache'
    assert list(tmp_path.iterdir()) == [destination]


def test_successful_cache_write_leaves_valid_json(tmp_path):
    client = PyPIClient(cache_dir=tmp_path, delay=0)
    response = Mock(status_code=200)
    response.json.return_value = {'releases': {'1.0': []}}
    with patch.object(client.session, 'get', return_value=response):
        client.get_package_json('example')
    destination = client._get_cache_path('example')
    assert json.loads(destination.read_text()) == response.json.return_value
    assert list(tmp_path.iterdir()) == [destination]
