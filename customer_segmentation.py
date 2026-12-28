"""
DAG: Сегментация покупателей (RFM + KMeans).
Параметр as_of передаётся при ручном запуске.
"""
import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

default_args = {
    'owner': 'deeva',
    'depends_on_past': False,
    'start_date': datetime(2026, 10, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

dag = DAG(
    'customer_segmentation',
    default_args=default_args,
    description='Сегментация покупателей: RFM + KMeans',
    schedule_interval=None,
    catchup=False,
    params={'as_of': '2026-10-01'},
    tags=['dwh_final'],
)

# === 1. Создание таблиц ===
create_tables = PostgresOperator(
    task_id='create_tables',
    postgres_conn_id='postgres_default',
    sql="""
        CREATE TABLE IF NOT EXISTS raw_orders (
            order_id INTEGER, customer_id INTEGER, order_date DATE, 
            amount_rub INTEGER, status VARCHAR(20)
        );
        CREATE TABLE IF NOT EXISTS ods_orders (
            order_id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL, 
            order_date DATE NOT NULL, amount_rub INTEGER NOT NULL 
                CHECK (amount_rub > 0), 
            status VARCHAR(20) NOT NULL CHECK (status IN ('paid', 'cancelled'))
        );
        CREATE TABLE IF NOT EXISTS dds_customers (
            customer_id INTEGER PRIMARY KEY
        );
        CREATE TABLE IF NOT EXISTS dds_orders (
            order_id INTEGER PRIMARY KEY, 
            customer_id INTEGER NOT NULL,
            order_date DATE NOT NULL, amount_rub INTEGER NOT NULL, 
            status VARCHAR(20) NOT NULL
        );
        CREATE TABLE IF NOT EXISTS mart_customer_segments (
            as_of_date DATE NOT NULL, customer_id INTEGER NOT NULL, 
            k INTEGER NOT NULL, segment_id INTEGER NOT NULL,
            R INTEGER NOT NULL, F INTEGER NOT NULL, M INTEGER NOT NULL,
            oct_orders INTEGER NOT NULL DEFAULT 0, 
            oct_revenue INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (as_of_date, customer_id, k)
        );
        CREATE TABLE IF NOT EXISTS mart_model_metrics (
            as_of_date DATE NOT NULL, k INTEGER NOT NULL, params TEXT, 
            sse DOUBLE PRECISION, silhouette DOUBLE PRECISION,
            is_selected BOOLEAN DEFAULT FALSE, segment_sizes TEXT,
            PRIMARY KEY (as_of_date, k)
        );
        CREATE TABLE IF NOT EXISTS quality_checks (
            check_name VARCHAR(100) PRIMARY KEY, 
            violations INTEGER DEFAULT 0, 
            checked_at TIMESTAMP DEFAULT NOW()
        );
        CREATE INDEX IF NOT EXISTS idx_ods_orders_customer ON ods_orders(customer_id);
        CREATE INDEX IF NOT EXISTS idx_ods_orders_date ON ods_orders(order_date);
        CREATE INDEX IF NOT EXISTS idx_mart_segments_asof 
            ON mart_customer_segments(as_of_date);
    """,
    dag=dag,
)

# === 2. Загрузка CSV в Raw ===
def load_csv_to_raw(**kwargs):
    as_of = kwargs['params']['as_of']
    hook = PostgresHook(postgres_conn_id='postgres_default')
    
    hook.run("TRUNCATE TABLE raw_orders;")
    
    csv_path = '/opt/airflow/data/orders.csv'
    hook.copy_expert("COPY raw_orders FROM STDIN WITH CSV HEADER", csv_path)
    
    count = hook.get_first("SELECT COUNT(*) FROM raw_orders;")[0]
    print(f"Загружено строк в raw_orders: {count}")
    
    if count != 42878:
        raise ValueError(f"Ожидалось 42878 строк, получено {count}")
    
    hook.run("""
        INSERT INTO quality_checks (check_name, violations) 
        VALUES ('raw_row_count', 0)
        ON CONFLICT (check_name) DO UPDATE SET violations=0, checked_at=NOW();
    """)

load_raw = PythonOperator(
    task_id='load_raw',
    python_callable=load_csv_to_raw,
    provide_context=True,
    dag=dag,
)

# === 3. Очистка: Raw → ODS (удаление точных дубликатов) ===
ods_transform = PostgresOperator(
    task_id='ods_transform',
    postgres_conn_id='postgres_default',
    sql="""
        TRUNCATE TABLE ods_orders;
        INSERT INTO ods_orders 
        SELECT DISTINCT order_id, customer_id, order_date, amount_rub, status
        FROM raw_orders;
    """,
    dag=dag,
)

# === 4. Проверки ODS ===
def check_ods(**kwargs):
    hook = PostgresHook(postgres_conn_id='postgres_default')
    
    count = hook.get_first("SELECT COUNT(*) FROM ods_orders;")[0]
    if count != 42778:
        raise ValueError(f"ODS: ожидалось 42778 строк, получено {count}")
    
    dups = hook.get_first("""
        SELECT COUNT(*) FROM (
            SELECT order_id FROM ods_orders 
            GROUP BY order_id HAVING COUNT(*) > 1
        ) t;
    """)[0]
    if dups > 0:
        raise ValueError(f"ODS: найдено {dups} дубликатов order_id")
    
    invalid = hook.get_first("""
        SELECT COUNT(*) FROM ods_orders 
        WHERE customer_id IS NULL OR order_date IS NULL 
              OR amount_rub <= 0 
              OR status NOT IN ('paid', 'cancelled');
    """)[0]
    if invalid > 0:
        raise ValueError(f"ODS: найдено {invalid} некорректных записей")
    
    conflicts = hook.get_first("""
        SELECT COUNT(*) FROM (
            SELECT order_id 
            FROM ods_orders 
            GROUP BY order_id 
            HAVING COUNT(DISTINCT (customer_id, order_date, amount_rub, status)) > 1
        ) t;
    """)[0]
    if conflicts > 0:
        raise ValueError(f"ODS: найдено {conflicts} конфликтов order_id")
    
    hook.run("""
        INSERT INTO quality_checks (check_name, violations) 
        VALUES ('ods_checks', 0)
        ON CONFLICT (check_name) DO UPDATE SET violations=0, checked_at=NOW();
    """)
    print("✅ Все проверки ODS пройдены")

check_ods_task = PythonOperator(
    task_id='check_ods',
    python_callable=check_ods,
    provide_context=True,
    dag=dag,
)

# === 5. DDS: сущности и связи (ИСПРАВЛЕНО: убран FK, добавлен CASCADE) ===
dds_transform = PostgresOperator(
    task_id='dds_transform',
    postgres_conn_id='postgres_default',
    sql="""
        -- Сначала зависимая таблица, потом основная
        TRUNCATE TABLE dds_orders CASCADE;
        TRUNCATE TABLE dds_customers CASCADE;
        
        INSERT INTO dds_customers (customer_id)
        SELECT DISTINCT customer_id FROM ods_orders;
        
        INSERT INTO dds_orders 
        SELECT order_id, customer_id, order_date, amount_rub, status 
        FROM ods_orders;
    """,
    dag=dag,
)

# === 6. Очистка mart перед записью (идемпотентность) ===
clean_mart = PostgresOperator(
    task_id='clean_mart',
    postgres_conn_id='postgres_default',
    sql="""
        DELETE FROM mart_customer_segments WHERE as_of_date = '{{ params.as_of }}'::date;
        DELETE FROM mart_model_metrics WHERE as_of_date = '{{ params.as_of }}'::date;
    """,
    dag=dag,
)

# === 7. PySpark: RFM + KMeans + публикация ===
def run_pyspark(**kwargs):
    import subprocess
    as_of = kwargs['params']['as_of']
    script_path = '/opt/airflow/pyspark/segmentation.py'
    
    cmd = [
        'python', script_path, as_of
    ]
    
    result = subprocess.run(
        cmd, capture_output=True, text=True, timeout=600
    )
    print("STDOUT:", result.stdout[-2000:] if result.stdout else "")
    print("STDERR:", result.stderr[-2000:] if result.stderr else "")
    
    if result.returncode != 0:
        raise RuntimeError(
            f"PySpark завершился с кодом {result.returncode}. "
            f"STDERR: {result.stderr[-500:]}"
        )
    
    print("✅ PySpark выполнен успешно")

run_spark = PythonOperator(
    task_id='run_pyspark',
    python_callable=run_pyspark,
    provide_context=True,
    dag=dag,
)

# === 8. Финальные проверки Mart ===
def check_mart(**kwargs):
    hook = PostgresHook(postgres_conn_id='postgres_default')
    as_of = kwargs['params']['as_of']
    
    selected = hook.get_first(f"""
        SELECT COUNT(*) FROM mart_model_metrics 
        WHERE as_of_date = '{as_of}' AND is_selected = true;
    """)[0]
    if selected != 1:
        raise ValueError(f"Должна быть выбрана 1 модель, найдено: {selected}")
    
    segs = hook.get_first(f"""
        SELECT COUNT(DISTINCT segment_id) 
        FROM mart_customer_segments WHERE as_of_date = '{as_of}';
    """)[0]
    if segs == 0:
        raise ValueError("В mart_customer_segments нет сегментов")
    
    sum_m = hook.get_first(f"""
        SELECT COALESCE(SUM(M), 0) 
        FROM mart_customer_segments WHERE as_of_date = '{as_of}';
    """)[0]
    sum_ods = hook.get_first("""
        SELECT COALESCE(SUM(amount_rub), 0) FROM ods_orders 
        WHERE status = 'paid' 
              AND order_date >= '2026-07-03' 
              AND order_date < '2026-10-01';
    """)[0]
    
    if abs(sum_m - sum_ods) > 1.0:
        raise ValueError(f"Несовпадение суммы M: Mart={sum_m}, ODS={sum_ods}")
    
    orphan = hook.get_first(f"""
        SELECT COUNT(*) FROM mart_customer_segments m
        LEFT JOIN dds_customers c ON m.customer_id = c.customer_id
        WHERE m.as_of_date = '{as_of}' AND c.customer_id IS NULL;
    """)[0]
    if orphan > 0:
        raise ValueError(f"Найдено {orphan} клиентов без связи в DDS")
    
    hook.run(f"""
        INSERT INTO quality_checks (check_name, violations) 
        VALUES ('mart_checks', 0)
        ON CONFLICT (check_name) DO UPDATE SET violations=0, checked_at=NOW();
    """)
    print(f"✅ Все проверки Mart пройдены. Сегментов: {segs}, Сумма M: {sum_m}")

check_mart_task = PythonOperator(
    task_id='check_mart',
    python_callable=check_mart,
    provide_context=True,
    dag=dag,
)

# === Граф зависимостей ===
create_tables >> load_raw >> ods_transform >> check_ods_task >> dds_transform >> clean_mart >> run_spark >> check_mart_task
