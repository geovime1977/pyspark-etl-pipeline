"""
PySpark ETL Pipeline — Processamento de Eventos de Usuário
Caso A: Converter logs brutos (JSON) em tabela Delta Lake analítica otimizada.

NOTA DE EXECUÇÃO:
  - Este script usa sintaxe PySpark real.
  - Para rodar LOCALMENTE: pip install pyspark delta-spark
  - Para rodar no DATABRICKS: copie as células diretamente em um notebook.
  - A seção marcada com [DATABRICKS ONLY] usa APIs exclusivas da plataforma.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    DoubleType, TimestampType, MapType
)
from pyspark.sql.window import Window
import json, os

# ══════════════════════════════════════════════════════════
# 1. INICIALIZAR SPARK (local)
# [DATABRICKS ONLY] Em Databricks, 'spark' já existe no contexto do notebook.
# ══════════════════════════════════════════════════════════

spark = (SparkSession.builder
         .appName("UserEventsPipeline")
         .master("local[*]")
         .config("spark.sql.shuffle.partitions", "4")   # ajustar para cluster
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# ══════════════════════════════════════════════════════════
# 2. SCHEMA EXPLÍCITO (boa prática: nunca usar inferSchema em produção)
# ══════════════════════════════════════════════════════════

event_schema = StructType([
    StructField("event_id",   StringType(),    False),
    StructField("user_id",    StringType(),    False),
    StructField("session_id", StringType(),    True),
    StructField("event_type", StringType(),    False),
    StructField("ts",         LongType(),      False),   # epoch ms
    StructField("properties", StringType(),    True),    # JSON string
    StructField("platform",   StringType(),    True),
    StructField("country",    StringType(),    True),
])

# ══════════════════════════════════════════════════════════
# 3. GERAÇÃO DE DADOS SINTÉTICOS (substitui leitura de S3/ADLS)
# [DATABRICKS ONLY] Em produção: spark.read.json("s3://bucket/events/dt=*/")
# ══════════════════════════════════════════════════════════

import random, time
random.seed(42)

BASE_TS = int(time.time()) * 1000
USERS   = [f"usr_{i:05d}" for i in range(1000)]
EVENTS  = ["page_view", "click", "purchase", "add_to_cart",
           "search", "login", "logout", "error"]
COUNTRIES = ["BR", "AR", "MX", "CO", "CL"]
PLATFORMS = ["web", "android", "ios"]

rows = []
for _ in range(50_000):
    user = random.choice(USERS)
    rows.append({
        "event_id":   f"evt_{random.randint(10**9, 10**10)}",
        "user_id":    user,
        "session_id": f"sess_{random.randint(10**6, 10**7)}",
        "event_type": random.choice(EVENTS),
        "ts":         BASE_TS - random.randint(0, 7 * 24 * 3600 * 1000),  # últimos 7 dias
        "properties": json.dumps({
            "page":     random.choice(["home", "pdp", "cart", "checkout", "search"]),
            "value":    round(random.uniform(10, 500), 2) if random.random() > 0.7 else None,
            "item_id":  f"sku_{random.randint(1000, 9999)}" if random.random() > 0.5 else None,
        }),
        "platform": random.choice(PLATFORMS),
        "country":  random.choice(COUNTRIES),
    })

raw_df = spark.createDataFrame(rows, schema=event_schema)
print(f"Eventos brutos carregados: {raw_df.count():,}")

# ══════════════════════════════════════════════════════════
# 4. CAMADA BRONZE → SILVER (limpeza e tipagem)
# ══════════════════════════════════════════════════════════

silver_df = (
    raw_df
    # Converter epoch ms → timestamp
    .withColumn("event_ts",
                F.to_timestamp(F.col("ts") / 1000))
    # Extrair data de partição
    .withColumn("event_date",
                F.to_date("event_ts"))
    # Parse do JSON de properties
    .withColumn("props",
                F.from_json("properties",
                            MapType(StringType(), StringType())))
    # Extrair campos do JSON
    .withColumn("page",    F.col("props.page"))
    .withColumn("value",   F.col("props.value").cast(DoubleType()))
    .withColumn("item_id", F.col("props.item_id"))
    # Normalização
    .withColumn("platform", F.lower(F.trim("platform")))
    .withColumn("country",  F.upper(F.trim("country")))
    # Remover duplicatas (idempotência — re-runs seguros)
    .dropDuplicates(["event_id"])
    # Filtrar eventos inválidos
    .filter(F.col("event_type").isNotNull())
    .filter(F.col("user_id").isNotNull())
    # Selecionar colunas finais (drop colunas brutas)
    .select("event_id", "user_id", "session_id", "event_type",
            "event_ts", "event_date", "platform", "country",
            "page", "value", "item_id")
)

print(f"Silver após limpeza: {silver_df.count():,} eventos")

# ══════════════════════════════════════════════════════════
# 5. CAMADA GOLD — AGREGAÇÕES ANALÍTICAS
# ══════════════════════════════════════════════════════════

# 5.1 Métricas diárias por usuário (base para ML de churn)
user_daily = (
    silver_df
    .groupBy("user_id", "event_date")
    .agg(
        F.count("event_id").alias("total_events"),
        F.countDistinct("session_id").alias("sessions"),
        F.sum(F.when(F.col("event_type") == "purchase", F.col("value"))
              .otherwise(0)).alias("revenue"),
        F.sum(F.when(F.col("event_type") == "purchase", 1)
              .otherwise(0)).alias("purchases"),
        F.sum(F.when(F.col("event_type") == "error", 1)
              .otherwise(0)).alias("errors"),
        F.countDistinct("platform").alias("platforms_used"),
    )
)

# 5.2 Feature window: rolling 7 dias por usuário
w7 = (Window
      .partitionBy("user_id")
      .orderBy("event_date")
      .rowsBetween(-6, 0))   # janela de 7 dias

user_features = (
    user_daily
    .withColumn("events_7d",    F.sum("total_events").over(w7))
    .withColumn("sessions_7d",  F.sum("sessions").over(w7))
    .withColumn("revenue_7d",   F.sum("revenue").over(w7))
    .withColumn("purchases_7d", F.sum("purchases").over(w7))
    .withColumn("errors_7d",    F.sum("errors").over(w7))
    .withColumn("active_days_7d",
                F.count("event_date").over(w7))
)

# 5.3 KPIs de negócio por país × plataforma × dia
business_kpis = (
    silver_df
    .filter(F.col("event_date") >= F.date_sub(F.current_date(), 7))
    .groupBy("event_date", "country", "platform")
    .agg(
        F.countDistinct("user_id").alias("dau"),
        F.countDistinct("session_id").alias("sessions"),
        F.sum(F.when(F.col("event_type") == "purchase",
                     F.col("value")).otherwise(0)).alias("gmv"),
        F.avg(F.when(F.col("event_type") == "purchase",
                     F.col("value"))).alias("avg_ticket"),
        F.sum(F.when(F.col("event_type") == "purchase", 1)
              .otherwise(0)).alias("transactions"),
    )
    .withColumn("conversion_rate",
                F.col("transactions") / F.col("sessions"))
    .orderBy("event_date", "country", "platform")
)

print(f"\nGold — user_features: {user_features.count():,} linhas")
print(f"Gold — business_kpis: {business_kpis.count():,} linhas")

# ══════════════════════════════════════════════════════════
# 6. RELATÓRIO DE QUALIDADE DE DADOS
# ══════════════════════════════════════════════════════════

total = silver_df.count()
print(f"\n--- Qualidade dos dados (Silver) ---")
for col_name in ["value", "item_id", "page"]:
    nulls = silver_df.filter(F.col(col_name).isNull()).count()
    print(f"  {col_name:<12}: {nulls:>6,} nulos ({nulls/total:.1%})")

print(f"\n--- Top 5 event_types ---")
(silver_df
 .groupBy("event_type")
 .count()
 .orderBy(F.desc("count"))
 .limit(5)
 .show(truncate=False))

print(f"--- GMV últimos 7 dias por país ---")
(business_kpis
 .groupBy("country")
 .agg(F.sum("gmv").alias("gmv_total"),
      F.sum("transactions").alias("txns"))
 .orderBy(F.desc("gmv_total"))
 .show(truncate=False))

# ══════════════════════════════════════════════════════════
# [DATABRICKS ONLY] 7. ESCRITA EM DELTA LAKE
# ══════════════════════════════════════════════════════════
# Em produção no Databricks, descomentar:
#
# silver_df.write \
#     .format("delta") \
#     .mode("overwrite") \
#     .partitionBy("event_date") \
#     .saveAsTable("analytics.silver.user_events")
#
# business_kpis.write \
#     .format("delta") \
#     .mode("overwrite") \
#     .saveAsTable("analytics.gold.business_kpis_daily")
#
# Para merge incremental (UPSERT — idempotente):
# from delta.tables import DeltaTable
# dt = DeltaTable.forName(spark, "analytics.silver.user_events")
# dt.alias("t").merge(
#     silver_df.alias("s"),
#     "t.event_id = s.event_id"
# ).whenNotMatchedInsertAll().execute()

spark.stop()
print("\nPipeline concluído.")
