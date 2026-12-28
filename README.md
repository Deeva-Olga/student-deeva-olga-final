# DWH Final: Сегментация покупателей

## Описание проекта

Проект реализует ETL-пайплайн для сегментации покупателей интернет-магазина на основе RFM-анализа и кластеризации KMeans.

## Архитектура
CSV (orders.csv)
→ Raw (raw_orders)
→ ODS (ods_orders)
→ DDS (dds_customers, dds_orders)
→ Mart (mart_customer_segments, mart_model_metrics)


## Технологический стек

- **Airflow 2.7.3** — оркестрация пайплайна
- **PostgreSQL 15** — хранилище данных
- **PySpark 3.5.1** — обработка данных и ML
- **Docker Compose** — контейнеризация

## Структура проекта
dwh_final/
- ├── dags/
- │ └── customer_segmentation.py # DAG Airflow
- ├── pyspark/
- │ └── segmentation.py # Скрипт сегментации
- ├── data/
- │ └── orders.csv # Исходные данные
- ├── sql/
- │ └── init.sql # Инициализация БД
- ├── docker-compose.yml # Конфигурация Docker
- └── README.md # Этот файл


## Запуск проекта

### 1. Запуск инфраструктуры

```bash
cd dwh_final
docker-compose up -d
```

2. Доступ к Airflow
URL: http://localhost:8080
Логин: admin
Пароль: admin
3. Запуск DAG
```bash
docker exec dwh_final_webserver airflow dags trigger customer_segmentation \
    --conf '{"as_of": "2026-10-01"}'
```

Проверочный SQL
```sql
-- Метрики моделей
SELECT k, sse, silhouette, is_selected, segment_sizes 
FROM mart_model_metrics WHERE as_of_date = '2026-10-01';
-- Профили сегментов выбранной модели
SELECT segment_id, COUNT(*) as customers, 
       ROUND(AVG(R)::numeric, 1) as avg_R,
       ROUND(AVG(F)::numeric, 1) as avg_F,
       ROUND(AVG(M)::numeric, 0) as avg_M,
       ROUND(AVG(oct_orders)::numeric, 2) as avg_oct_orders,
       ROUND(AVG(oct_revenue)::numeric, 0) as avg_oct_revenue,
       ROUND(100.0 * SUM(CASE WHEN oct_orders > 0 THEN 1 ELSE 0 END) / COUNT(*), 1) as pct_returned
FROM mart_customer_segments
WHERE as_of_date = '2026-10-01' AND k = 2
GROUP BY segment_id ORDER BY segment_id;
```

Результаты сегментации
Когорта: 4952 клиента
Выбрана модель: k=2 (silhouette=0.6703 > 0.6025 у k=4)
| Сегмент | Клиентов | R (дней) | F (заказов) | M (руб) |
|---|----------|----------|--------|--------|
| 0 | 1491 (30.1%) | 5.4 | 12.2 | 24 963 |
| 1 | 1491 (30.1%) | 29.4 | 4.0 | 6 079 |

Интерпретация:
Сегмент 0 — "Активные": недавно покупали, часто, средние траты
Сегмент 1 — "Риск ухода": давно не покупали, редко, низкие траты

Рекомендации по удержанию
- Сегмент 0: Программа лояльности, эксклюзивные предложения
- Сегмент 1: Персональные скидки, email-кампании с напоминанием о бренде

Оптимизация запросов

```bash
EXPLAIN ANALYZE
SELECT segment_id, COUNT(*) as customers, AVG(M) as avg_M
FROM mart_customer_segments
WHERE as_of_date = '2026-10-01' AND k = 2
GROUP BY segment_id;
```

Результат: 0.665 ms, Seq Scan на 4979 строк.
