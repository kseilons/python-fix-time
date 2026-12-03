import sys
import os
from unittest.mock import patch

import pytest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from ttf_pipeline.clients.hdfs_client import webhdfs_mkdirs, webhdfs_upload
from scripts.spark_analytics import parse_cvss_score, map_cwe_category, version_key, match_fix_udf


def test_parse_cvss_score_valid():
    vector = "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H"
    score = parse_cvss_score(vector)
    assert score == 9.8


def test_parse_cvss_score_invalid():
    assert parse_cvss_score(None) is None
    assert parse_cvss_score("INVALID_VECTOR") is None


def test_map_cwe_category():
    assert map_cwe_category(["CWE-79"]) == "XSS (Межсайтовый скриптинг)"
    assert map_cwe_category(["CWE-89"]) == "SQL-инъекции"
    assert map_cwe_category(["CWE-9999"]) == "Прочие CWE"
    assert map_cwe_category([]) == "Другое / Не указано"


def test_version_key():
    assert version_key("1.2.10") > version_key("1.2.2")
    assert version_key("2.0.0") > version_key("1.9.9")


def test_match_fix_udf_prefers_stable_over_prerelease():
    fixed_versions = ["1.2.0rc1", "1.2.0"]
    releases = {
        "1.2.0rc1": "2024-01-01T10:00:00Z",
        "1.2.0": "2024-01-05T10:00:00Z",
        "1.1.0": "2023-12-01T10:00:00Z",
    }
    matched_ver, matched_dt, total_rel = match_fix_udf(fixed_versions, releases)
    assert matched_ver == "1.2.0"
    assert matched_dt == "2024-01-05T10:00:00Z"
    assert total_rel == 3


def test_webhdfs_mkdirs_success():
    with patch("ttf_pipeline.clients.hdfs_client._http_put", return_value=(200, None, '{"boolean": true}')) as mock_put:
        webhdfs_mkdirs("namenode:9870", "/bigdata/raw", user="root", retries=1)
    mock_put.assert_called_once_with(
        "namenode:9870",
        "/webhdfs/v1/bigdata/raw?op=MKDIRS&user.name=root",
    )


def test_webhdfs_upload_follows_datanode_redirect():
    calls = []

    def fake_put(netloc, target, body=b"", headers=None, timeout=30):
        calls.append((netloc, target, body, headers))
        if netloc == "namenode:9870":
            return 307, "http://datanode:9864/webhdfs/v1/bigdata/raw/vuln_raw_stream.json?op=CREATE&namenoderpcaddress=namenode:9000", ""
        return 201, None, ""

    with patch("ttf_pipeline.clients.hdfs_client._http_put", side_effect=fake_put):
        webhdfs_upload("namenode:9870", "/bigdata/raw/vuln_raw_stream.json", b'{"a": 1}\n', retries=1)

    assert len(calls) == 2
    assert calls[0][0] == "namenode:9870"
    assert calls[1][0] == "datanode:9864"
    assert calls[1][2] == b'{"a": 1}\n'


def test_webhdfs_upload_raises_without_redirect():
    with patch("ttf_pipeline.clients.hdfs_client._http_put", return_value=(500, None, "Server Error")):
        with pytest.raises(RuntimeError, match="Ошибка получения редиректа NameNode"):
            webhdfs_upload("namenode:9870", "/bigdata/raw/test.json", b"{}", retries=1)
