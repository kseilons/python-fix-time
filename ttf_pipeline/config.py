import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
DATA_RAW_DIR = DATA_DIR / "raw"
DATA_PROCESSED_DIR = DATA_DIR / "processed"

OSV_PYPI_URL = "https://osv-vulnerabilities.storage.googleapis.com/PyPI/all.zip"
OSV_RAW_DIR = DATA_RAW_DIR / "osv"
OSV_ZIP_PATH = DATA_RAW_DIR / "osv_pypi_all.zip"
OSV_PARQUET_PATH = DATA_RAW_DIR / "osv_pypi_parsed.parquet"

PYPI_API_BASE_URL = "https://pypi.org/pypi/{package}/json"
PYPI_RELEASES_CACHE_DIR = DATA_RAW_DIR / "pypi_releases"
PYPI_USER_AGENT = "Time-to-Fix-Research/1.0 (University Big Data Project; safonov.ai@edu.spbstu.ru)"
DEFAULT_REQUEST_TIMEOUT = 15
DEFAULT_REQUEST_DELAY = 0.05
DEFAULT_MAX_RETRIES = 3

TTF_DATASET_PARQUET_PATH = DATA_PROCESSED_DIR / "ttf_dataset.parquet"
SPARK_FINAL_JSON_DIR = DATA_PROCESSED_DIR / "ttf_spark_final.json"

# Kafka
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "vuln-raw-stream")

# Hadoop HDFS & WebHDFS
HDFS_NAMENODE = os.getenv("HDFS_NAMENODE", "namenode:9870")
HDFS_DIR = os.getenv("HDFS_DIR", "/bigdata/raw")
HDFS_RAW_FILE_PATH = f"{HDFS_DIR}/vuln_raw_stream.json"
HDFS_USER = os.getenv("HDFS_USER", "root")

# Apache Spark
SPARK_DEFAULT_FS = os.getenv("SPARK_DEFAULT_FS", "hdfs://namenode:9000")
HDFS_RAW_PATH = os.getenv("HDFS_RAW_PATH", f"{SPARK_DEFAULT_FS}{HDFS_RAW_FILE_PATH}")
HDFS_OUT_PATH = os.getenv("HDFS_OUT_PATH", f"{SPARK_DEFAULT_FS}/bigdata/processed/ttf_spark_final.parquet")
LOCAL_OUT_JSON = os.getenv("LOCAL_OUT_JSON", "file:///app/data/processed/ttf_spark_final.json")

# Elasticsearch
ES_HOST = os.getenv("ES_HOST", "http://elasticsearch:9200")
ES_INDEX = os.getenv("ES_INDEX", "pypi-vulnerabilities")
