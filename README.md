# 🚲 CityBikes ELT Pipeline & Analytics
## 📌 Цель проекта
Проект представляет собой **полный end-to-end ELT-пайплайн**, который собирает данные о велошеринге по всему миру из API CityBikes, прогоняет их через все стадии обработки и визуализирует для поиска бизнес-инсайтов.

**Задачи, которые решает проект:**
1. Эмуляция транзакционной базы данных (OLTP) на основе сырых JSON-файлов.
2. Построение плоской витрины данных (One Big Table) с помощью Spark для оптимизации аналитических запросов.
3. Перенос витрины в быструю колоночную СУБД (ClickHouse) для моментальной аналитики.
4. Создание интерактивного дашборда в Metabase для бизнес-пользователей.
---
## 🚀 Как запустить проект
### ⚠️ Системные требования
Для комфортной работы всех сервисов (Airflow, Spark, Hadoop, ClickHouse, Metabase) ваш компьютер должен иметь:
*   Установленный **Docker Desktop** (рекомендуется выделить не менее **8–12 ГБ оперативной памяти** в настройках Docker).
*   Установленный **Docker Compose**.
*   Свободное место на диске (не менее **15 ГБ** для образов).

### Шаг 1. Подготовка Docker-сети
Так как проект разделен на несколько изолированных `docker-compose` файлов, для их связи необходимо создать общую сеть. Выполните в терминале:
```bash
docker network create data-platform-net --subnet 172.20.20.0/24
```
### Шаг 2. Запуск инфраструктуры
```bash
cd hadoop
docker-compose up -d
cd ../clickhouse
docker-compose up -d
cd ../airflow
docker-compose up -d --build
cd ../metabase
docker-compose up -d
```
### Шаг 3. Настройка подключений в Airflow
Перед запуском DAG-ов необходимо создать подключения в Airflow UI:
1. Создать Spark Connection
2. Создать ClickHouse Connection
3. Создать PostgreSQL Connection (перед этим создайте локальную базу данных для raw слоя)
---
### 🔗 Доступные веб-интерфейсы после запуска:
1. Apache Airflow: http://localhost:8080
2. Spark Master UI: http://localhost:8082
3. HDFS NameNode UI: http://localhost:9870
4. Metabase: http://localhost:3000
---
## Обзор дагов
Первым запускается load_first_data_processing_dag, после того как он отработает, при помощи триггера запускается build_obt_to_hdfs_processing_dag. После того как отработает второй даг, при помощи триггера запускается последний даг hdfs_to_clickhouse_processing_dag. Как последний даг отработает, то весь процесс будет пройден. От складирования данных в PostgreSQL - до отображения дашбордта в Metabase.
1. load_first_data_processing_dag — загружает JSON-файлы в PostgreSQL
2. build_obt_to_hdfs_processing_dag — собирает витрину данных и сохраняет её в HDFS
3. hdfs_to_clickhouse_processing_dag — переносит готовую витрину из HDFS в ClickHouse
---
## 🏗 Архитектура решения
```mermaid
graph TD
    %% Источники
    A[API CityBikes / JSON files] -->|Extract & Load| B[(PostgreSQL Raw Layer)]
    
    %% Обработка
    B -->|Spark Transformations| C[HDFS Data Mart Layer<br/>One Big Table]
    
    %% Аналитика
    C -->|Spark / Pandas| D[(ClickHouse Analytical DB)]
    
    %% Визуализация
    D -->|SQL Queries| E[Metabase Dashboard]
    
    %% Оркестрация
    F[Apache Airflow] -.->|Orchestrates| A
    F -.->|Orchestrates| C
    F -.->|Orchestrates| D