"""
RFM + KMeans сегментация покупателей.
URL БД задаётся через ENV: SPARK_PG_URL (по умолчанию localhost:5433)
"""
import os
import sys
import json
from datetime import datetime, timedelta
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import VectorAssembler, StandardScaler

def main():
    as_of_str = sys.argv[1] if len(sys.argv) > 1 else "2026-10-01"
    as_of = datetime.strptime(as_of_str, "%Y-%m-%d")
    
    start_rfm = (as_of - timedelta(days=90)).strftime("%Y-%m-%d")
    end_rfm = as_of.strftime("%Y-%m-%d")
    start_oct = as_of.strftime("%Y-%m-%d")
    end_oct = (as_of + timedelta(days=31)).strftime("%Y-%m-%d")
    
    print(f"AS_OF: {as_of_str}")
    print(f"RFM window: [{start_rfm}, {end_rfm})")
    print(f"Oct window: [{start_oct}, {end_oct})")
    
    spark = SparkSession.builder \
        .appName("DWH_Final_Segmentation") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    
    # URL БД из ENV или по умолчанию
    pg_url = os.environ.get("SPARK_PG_URL", "localhost:5433")
    jdbc_url = f"jdbc:postgresql://{pg_url}/dwh_final"
    jdbc_props = {
        "user": "deeva",
        "password": "deeva123",
        "driver": "org.postgresql.Driver"
    }
    print(f"Connecting to: {jdbc_url}")
    
    print("Чтение из ods_orders...")
    df = spark.read.jdbc(url=jdbc_url, table="ods_orders", properties=jdbc_props)
    df_paid = df.filter(F.col("status") == "paid")
    
    print("Расчёт R, F, M...")
    rfm_window = df_paid.filter(
        (F.col("order_date") >= start_rfm) & (F.col("order_date") < end_rfm)
    )
    
    rfm = rfm_window.groupBy("customer_id").agg(
        F.datediff(F.lit(end_rfm), F.max("order_date")).alias("R"),
        F.count("order_id").alias("F"),
        F.sum("amount_rub").alias("M")
    )
    
    rfm_count = rfm.count()
    print(f"Клиентов в когорте: {rfm_count}")
    
    print("Стандартизация...")
    assembler = VectorAssembler(inputCols=["R", "F", "M"], outputCol="features_raw")
    df_vec = assembler.transform(rfm)
    
    scaler = StandardScaler(inputCol="features_raw", outputCol="features", withStd=True, withMean=True)
    scaler_model = scaler.fit(df_vec)
    df_scaled = scaler_model.transform(df_vec)
    
    scaler_params = {
        "mean_R": float(scaler_model.mean[0]),
        "mean_F": float(scaler_model.mean[1]),
        "mean_M": float(scaler_model.mean[2]),
        "std_R": float(scaler_model.std[0]),
        "std_F": float(scaler_model.std[1]),
        "std_M": float(scaler_model.std[2])
    }
    print(f"Scaler params: {scaler_params}")
    
    print("Обучение KMeans...")
    results = []
    best_model = None
    best_k = None
    max_silhouette = -1.0
    
    for k in [2, 4]:
        print(f"  k={k}...")
        kmeans = KMeans(featuresCol="features", k=k, seed=42, maxIter=30, initMode="k-means||")
        model = kmeans.fit(df_scaled)
        predictions = model.transform(df_scaled)
        
        sse = model.summary.trainingCost
        
        evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="prediction", metricName="silhouette")
        silhouette = evaluator.evaluate(predictions)
        
        sizes = predictions.groupBy("prediction").count().orderBy("prediction").collect()
        sizes_dict = {int(r["prediction"]): int(r["count"]) for r in sizes}
        
        results.append({
            "k": k, "sse": float(sse), "silhouette": float(silhouette),
            "segment_sizes": json.dumps(sizes_dict),
            "params": json.dumps(scaler_params)
        })
        print(f"    SSE={sse:.2f}, Silhouette={silhouette:.4f}, Sizes={sizes_dict}")
        
        if silhouette > max_silhouette or (silhouette == max_silhouette and k == 2):
            max_silhouette = silhouette
            best_model = model
            best_k = k
    
    print(f"Выбрана модель: k={best_k}, silhouette={max_silhouette:.4f}")
    
    print("Октябрьские метрики...")
    predictions_best = best_model.transform(df_scaled)
    
    oct_window = df_paid.filter(
        (F.col("order_date") >= start_oct) & (F.col("order_date") < end_oct)
    ).groupBy("customer_id").agg(
        F.count("order_id").alias("oct_orders"),
        F.sum("amount_rub").alias("oct_revenue")
    )
    
    final_mart = predictions_best.join(oct_window, on="customer_id", how="left") \
        .withColumn("oct_orders", F.coalesce("oct_orders", F.lit(0))) \
        .withColumn("oct_revenue", F.coalesce("oct_revenue", F.lit(0))) \
        .select(
            F.lit(as_of_str).cast("date").alias("as_of_date"),
            "customer_id",
            F.lit(best_k).alias("k"),
            F.col("prediction").alias("segment_id"),
            "R", "F", "M", "oct_orders", "oct_revenue"
        )
    
    print("Публикация в PostgreSQL...")
    final_mart.write.jdbc(
        url=jdbc_url, table="mart_customer_segments", 
        mode="append", properties=jdbc_props
    )
    
    metrics_df = spark.createDataFrame(results)
    metrics_df = metrics_df \
        .withColumn("as_of_date", F.lit(as_of_str).cast("date")) \
        .withColumn("is_selected", F.col("k") == best_k)
    
    metrics_df.write.jdbc(
        url=jdbc_url, table="mart_model_metrics", 
        mode="append", properties=jdbc_props
    )
    
    print("✅ Сегментация завершена!")
    spark.stop()

if __name__ == "__main__":
    main()
