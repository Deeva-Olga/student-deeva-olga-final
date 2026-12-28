-- Слои хранилища данных

-- RAW: сырые данные (все 42878 строк)
CREATE TABLE IF NOT EXISTS raw_orders (
    order_id INTEGER,
    customer_id INTEGER,
    order_date DATE,
    amount_rub INTEGER,
    status VARCHAR(20)
);

-- ODS: очищенные данные (42778 уникальных заказов)
CREATE TABLE IF NOT EXISTS ods_orders (
    order_id INTEGER PRIMARY KEY,
    customer_id INTEGER NOT NULL,
    order_date DATE NOT NULL,
    amount_rub INTEGER NOT NULL CHECK (amount_rub > 0),
    status VARCHAR(20) NOT NULL CHECK (status IN ('paid', 'cancelled'))
);

-- DDS: сущности и связи
CREATE TABLE IF NOT EXISTS dds_customers (
    customer_id INTEGER PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS dds_orders (
    order_id INTEGER PRIMARY KEY,
    customer_id INTEGER REFERENCES dds_customers(customer_id),
    order_date DATE NOT NULL,
    amount_rub INTEGER NOT NULL,
    status VARCHAR(20) NOT NULL
);

-- Витрина: сегменты клиентов
CREATE TABLE IF NOT EXISTS mart_customer_segments (
    as_of_date DATE NOT NULL,
    customer_id INTEGER NOT NULL,
    k INTEGER NOT NULL,
    segment_id INTEGER NOT NULL,
    R INTEGER NOT NULL,
    F INTEGER NOT NULL,
    M INTEGER NOT NULL,
    oct_orders INTEGER NOT NULL DEFAULT 0,
    oct_revenue INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (as_of_date, customer_id, k)
);

-- Метрики моделей
CREATE TABLE IF NOT EXISTS mart_model_metrics (
    as_of_date DATE NOT NULL,
    k INTEGER NOT NULL,
    params TEXT,
    sse DOUBLE PRECISION,
    silhouette DOUBLE PRECISION,
    is_selected BOOLEAN DEFAULT FALSE,
    segment_sizes TEXT,
    PRIMARY KEY (as_of_date, k)
);

-- Проверки качества
CREATE TABLE IF NOT EXISTS quality_checks (
    check_name VARCHAR(100) PRIMARY KEY,
    violations INTEGER DEFAULT 0,
    checked_at TIMESTAMP DEFAULT NOW()
);

-- Индексы
CREATE INDEX IF NOT EXISTS idx_ods_orders_customer ON ods_orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_ods_orders_date ON ods_orders(order_date);
CREATE INDEX IF NOT EXISTS idx_mart_segments_asof ON mart_customer_segments(as_of_date);
