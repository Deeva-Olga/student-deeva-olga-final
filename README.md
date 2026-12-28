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

Результаты сегментации
Модель k=2 (выбрана по Silhouette=0.5392)
| Сегмент | Клиентов | R (дней) | F (заказов) | M (руб) | Возврат в октябре |
|---|----------|----------|--------|--------|--------|
| 0 | 2769 (55.6%) | 21.7 | 3.9 | 92 380 | 85.1% |
| 1 | 2210 (44.4%) | 10.1 | 7.4 | 191 689 |	84.2% |


Интерпретация
- Сегмент 0 — "Уходящие": давно не покупали, мало заказов, низкие траты
- Сегмент 1 — "Лояльные": недавно покупали, часто, высокие траты
Рекомендации по удержанию
- Сегмент 0: Персональные скидки, email-кампании с напоминанием о бренде
- Сегмент 1: Программа лояльности, эксклюзивные предложения
Контрольные запуски
- Обычный запуск: Все задачи успешно выполнены
- Повторный запуск: Идемпотентность подтверждена (дубликатов нет)
- Запуск с ошибкой: DAG упал на проверке ODS (некорректные данные)
Оптимизация запросов

```bash
EXPLAIN ANALYZE
SELECT segment_id, COUNT(*) as customers, AVG(M) as avg_M
FROM mart_customer_segments
WHERE as_of_date = '2026-10-01' AND k = 2
GROUP BY segment_id;
```

Результат: 0.665 ms, Seq Scan на 4979 строк.
