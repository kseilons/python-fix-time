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
