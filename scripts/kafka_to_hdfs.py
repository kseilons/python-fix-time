import http.client
import json
import os
import time
import urllib.parse
from kafka import KafkaConsumer

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "vuln-raw-stream")
HDFS_NAMENODE = os.getenv("HDFS_NAMENODE", "namenode:9870")
HDFS_DIR = os.getenv("HDFS_DIR", "/bigdata/raw")
HDFS_FILE_PATH = f"{HDFS_DIR}/vuln_raw_stream.json"
HDFS_USER = os.getenv("HDFS_USER", "root")


def _http_put(
    netloc: str,
    target: str,
    body: bytes = b"",
    headers: dict[str, str] | None = None,
    timeout: int = 30,
) -> tuple[int, str | None, str]:
    """Execute an HTTP PUT request and return (status, location_header, body_text)."""
    req_headers = {"Content-Length": str(len(body))}
    if headers:
        req_headers.update(headers)
    conn = http.client.HTTPConnection(netloc, timeout=timeout)
    try:
        conn.request("PUT", target, body=body, headers=req_headers)
        resp = conn.getresponse()
        resp_body = resp.read().decode("utf-8", errors="replace")
        return resp.status, resp.getheader("Location"), resp_body
    finally:
        conn.close()


def webhdfs_mkdirs(
    namenode: str,
    hdfs_dir: str,
    user: str = HDFS_USER,
    retries: int = 5,
    retry_delay: float = 3.0,
) -> None:
    """Create a directory in HDFS via WebHDFS, retrying on transient SafeMode/network errors."""
    target = f"/webhdfs/v1{hdfs_dir}?op=MKDIRS&user.name={urllib.parse.quote(user)}"
    last_error = ""
    for attempt in range(1, retries + 1):
        try:
            status, _, body = _http_put(namenode, target)
            if status == 200:
                return
            last_error = f"Ошибка HDFS MKDIRS ({status}): {body}"
        except (OSError, http.client.HTTPException) as exc:
            last_error = f"Сетевая ошибка HDFS MKDIRS: {exc}"
        if attempt < retries:
            time.sleep(retry_delay)
    raise RuntimeError(last_error)


def webhdfs_upload(
    namenode: str,
    hdfs_path: str,
    data: bytes,
    user: str = HDFS_USER,
    retries: int = 5,
    retry_delay: float = 3.0,
) -> None:
    """Upload bytes to HDFS via the two-step WebHDFS CREATE flow (NameNode -> DataNode)."""
    init_target = f"/webhdfs/v1{hdfs_path}?op=CREATE&overwrite=true&user.name={urllib.parse.quote(user)}"
    last_error = ""

    for attempt in range(1, retries + 1):
        try:
            status, location, body = _http_put(namenode, init_target)
            if status != 307 or not location:
                last_error = f"Ошибка получения редиректа NameNode ({status}): {body}"
            else:
                parsed = urllib.parse.urlsplit(location)
                dn_target = f"{parsed.path}?{parsed.query}" if parsed.query else parsed.path
                dn_status, _, dn_body = _http_put(
                    parsed.netloc,
                    dn_target,
                    body=data,
                    headers={"Content-Type": "application/octet-stream"},
                    timeout=120,
                )
                if dn_status in (200, 201):
                    return
                last_error = f"Ошибка записи на DataNode ({dn_status}): {dn_body}"
        except (OSError, http.client.HTTPException) as exc:
            last_error = f"Сетевая ошибка WebHDFS: {exc}"

        if attempt < retries:
            time.sleep(retry_delay)

    raise RuntimeError(last_error)


def consume_and_upload_to_hdfs(
    kafka_broker: str = KAFKA_BROKER,
    kafka_topic: str = KAFKA_TOPIC,
    hdfs_namenode: str = HDFS_NAMENODE,
    hdfs_dir: str = HDFS_DIR,
    hdfs_file_path: str = HDFS_FILE_PATH,
    hdfs_user: str = HDFS_USER,
) -> tuple[int, int]:
    """Consume records from Kafka and upload them as JSONL to HDFS via WebHDFS."""
    consumer = KafkaConsumer(
        kafka_topic,
        bootstrap_servers=kafka_broker,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=5000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )
    try:
        lines = [json.dumps(msg.value, ensure_ascii=False) for msg in consumer]
    finally:
        consumer.close()

    if not lines:
        raise RuntimeError(f"В топике Kafka '{kafka_topic}' нет сообщений для записи в HDFS")

    payload = ("\n".join(lines) + "\n").encode("utf-8")
    webhdfs_mkdirs(hdfs_namenode, hdfs_dir, user=hdfs_user)
    webhdfs_upload(hdfs_namenode, hdfs_file_path, payload, user=hdfs_user)
    return len(lines), len(payload)


def main() -> None:
    """Consume vulnerability records from Kafka and stream them directly into HDFS."""
    print(f"\n--- Выгрузка из Kafka ({KAFKA_BROKER}) в HDFS ({HDFS_NAMENODE}{HDFS_FILE_PATH}) ---")
    t0 = time.time()
    count, payload_bytes = consume_and_upload_to_hdfs()
    elapsed = time.time() - t0
    size_mb = payload_bytes / (1024 * 1024)
    speed = size_mb / elapsed if elapsed > 0 else 0.0
    print(f"Успешно записано в HDFS: {count} записей ({size_mb:.2f} МБ) за {elapsed:.2f} с ({speed:.2f} МБ/с)")


if __name__ == "__main__":
    main()
