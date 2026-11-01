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
