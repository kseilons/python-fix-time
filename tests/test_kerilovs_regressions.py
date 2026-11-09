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
