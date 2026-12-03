#!/usr/bin/env bash
set -e

echo " [1/3] Сборка Docker-образов приложения и Spark"
echo "================================================================="
docker compose --profile pipeline build

echo " [2/3] Запуск сервисов кластера (Kafka, HDFS, Elasticsearch, Kibana) и ожидание healthcheck"
echo "================================================================="
docker compose up -d --wait

echo " [3/3] Проверка статуса контейнеров"
echo "================================================================="
docker compose ps
echo "Все сервисы успешно запущены и готовы к работе!"

