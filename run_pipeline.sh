#!/usr/bin/env bash
set -e

echo " Сборка образов и подготовка инфраструктуры (Kafka, HDFS, Elasticsearch, Kibana)"
echo "================================================================="
docker compose --profile pipeline build
docker compose up -d --wait

echo " Этап 1: Сбор данных (OSV + PyPI), потоковая передача в Kafka и HDFS"
echo "================================================================="
docker compose run --rm --no-deps ingestion

echo " Этап 2: Расчет Time-to-Fix, кластеризация K-Means и Random Forest"
echo "================================================================="
docker compose run --rm --no-deps spark-analytics

echo " Этап 3: Проверка стат. гипотез (SciPy) и загрузка в Elasticsearch"
echo "================================================================="
docker compose run --rm --no-deps hypotheses-elastic

echo " Конвейер завершен! Дашборд доступен: http://localhost:5601"
echo "================================================================="
