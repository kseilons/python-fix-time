# Анализ жизненного цикла уязвимостей в PyPI (Time-to-Fix)

Исследование времени устранения уязвимостей (**Time-to-Fix**, TTF) в экосистеме Python на основе открытых данных **OSV** и реестра **PyPI**.

## Источники данных
- [OSV PyPI Dump](https://osv-vulnerabilities.storage.googleapis.com/PyPI/all.zip)
- [PyPI JSON API](https://pypi.org/pypi/{package}/json)

## Структура репозитория

```text
python-fix-time/
├── data/
│   ├── raw/                        # Дампы OSV и кэш PyPI
│   └── processed/                  # ttf_dataset.parquet, ttf_dataset.csv и ttf_spark_final.json
├── scripts/
│   ├── run_ingestion.py            # Сбор данных и потоковая загрузка
│   ├── spark_analytics.py          # Расчет метрик, агрегации и модели машинного обучения
│   └── hypotheses_and_elastic.py   # Проверка гипотез и загрузка данных в хранилище
├── notebooks/
│   └── data_exploration.ipynb
├── ttf_pipeline/                   # Логика клиентов, парсеров и расчет метрик
├── legacy/                         # Скрипты сбора данных первого этапа
│   ├── fetch_osv.py                # Скачивание и парсинг дампа OSV
│   ├── fetch_pypi.py               # Сбор дат релизов из PyPI API
│   └── build_dataset.py            # Расчет TTF и сборка датасета
├── docker-compose.yml              # Конфигурация кластера и конвейера
├── docker-compose-test.yml         # Конфигурация запуска тестов
├── Dockerfile                      # Образ Python-приложения
├── Dockerfile.spark                # Образ Apache Spark с numpy
├── setup_env.sh                    # Сборка образов и запуск сервисов кластера
├── run_pipeline.sh                 # Запуск полного конвейера
├── kibana_dashboard.ndjson         # Конфигурация дашборда Kibana
├── requirements.txt
└── README.md
```

## Быстрый старт

```bash
pip install -r requirements.txt

# Сбор данных
python fetch_osv.py
python fetch_pypi.py
python build_dataset.py

# Анализ
jupyter notebook notebooks/data_exploration.ipynb
```

### Запуск распределенного конвейера (Docker Compose)

Проект полностью контейнеризирован и не требует локальной установки Python или `.venv`.

#### Вариант 1: Через shell-скрипты

```bash
# Сборка Docker-образов и запуск кластера (на Windows запускать из Git Bash)
bash setup_env.sh

# Запуск конвейера обработки данных
bash run_pipeline.sh
```

#### Вариант 2: Через `docker compose`

```bash
# 1. Сборка образов и запуск кластера (Kafka, HDFS, Elasticsearch, Kibana)
docker compose --profile pipeline build
docker compose up -d --wait

# 2. Последовательный запуск этапов конвейера (или в фоне: docker compose --profile pipeline up -d)
docker compose run --rm --no-deps ingestion
docker compose run --rm --no-deps spark-analytics
docker compose run --rm --no-deps hypotheses-elastic

# 3. Запуск тестов
docker compose -f docker-compose-test.yml run --rm tests
```

### Импорт дашборда в Kibana

1. Открыть `http://localhost:5601` -> меню слева сверху -> **Management -> Stack Management -> Kibana -> Saved Objects**.
2. Нажать **Import**, выбрать файл `kibana_dashboard.ndjson`, подтвердить загрузку.
3. Перейти в меню -> **Analytics -> Dashboards**, открыть **`PyPI Vulnerability Lifecycle Dashboard`** и выбрать период **Last 15 years** в правом верхнем углу.

## Датасет (`data/processed/ttf_dataset.parquet`)

| Колонка | Описание |
|---|---|
| `vuln_id` | Идентификатор уязвимости (GHSA / CVE / PYSEC) |
| `package_name` | Имя пакета |
| `published_at` | Дата публикации в OSV |
| `modified_at` | Дата обновления записи |
| `cwes` | Список CWE слабостей |
| `cvss_score` | Оценка критичности CVSS |
| `cvss_vector` | Вектор CVSS |
| `fixed_versions` | Исправленные версии (OSV) |
| `matched_fixed_version` | Выбранная исправленная стабильная версия |
| `fixed_release_datetime` | Дата релиза исправления в PyPI |
| `ttf_days` | Time-to-Fix: `(fixed_release - published) / 86400` |
| `fixed_before_published` | Исправлено до публичного раскрытия (CVD) |
