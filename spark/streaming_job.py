
import sys
import types
import os
from dotenv import load_dotenv
from monkdb import client
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, expr, avg, stddev_samp, lit
from pyspark.sql.types import StructType, StructField, StringType, LongType, BooleanType

# Spark 3.5 distutils compat
try:
    from distutils.version import LooseVersion  # noqa
except ImportError:
    import packaging.version
    sys.modules['distutils'] = types.ModuleType('distutils')
    sys.modules['distutils.version'] = types.ModuleType('distutils.version')
    sys.modules['distutils.version'].LooseVersion = packaging.version.Version

load_dotenv()

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "binance.agg_trades")

APP_NAME = os.getenv("SPARK_APP_NAME", "binance-streaming")
CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "/opt/checkpoints/structured_streaming")

DB_HOST = os.getenv("MONK_HOST", "monkdb")
DB_PORT = os.getenv("MONK_PORT", "4200")
DB_USER = os.getenv("MONK_USER", "admin")
DB_PASSWORD = os.getenv("MONK_PASS", "admin")
DB_SCHEMA = os.getenv("MONK_SCHEMA", "etl")

def get_connection():
    try:
        conn = client.connect(
            f"http://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}",
            username=DB_USER
        )
        print("✅ Connected to MonkDB.")
        return conn
    except Exception as e:
        print(f"❌ MonkDB connection failed: {e}")
        sys.exit(1)

CONN = get_connection()
CURSOR = CONN.cursor()

def init_schema():
    try:
        CURSOR.execute(f"CREATE SCHEMA IF NOT EXISTS {DB_SCHEMA}")
    except Exception:
        pass

    CURSOR.execute(f'''
        CREATE TABLE IF NOT EXISTS {DB_SCHEMA}.DIM_SYMBOL (
            symbol_key TEXT PRIMARY KEY
        )
    ''')
    CURSOR.execute(f'''
        CREATE TABLE IF NOT EXISTS {DB_SCHEMA}.DIM_EXCHANGE (
            exchange_key TEXT PRIMARY KEY
        )
    ''')
    CURSOR.execute(f'''
        CREATE TABLE IF NOT EXISTS {DB_SCHEMA}.DIM_TIME (
            ts TIMESTAMPTZ PRIMARY KEY,
            date TEXT,
            hour INT,
            minute INT
        )
    ''')
    CURSOR.execute(f'''
        CREATE TABLE IF NOT EXISTS {DB_SCHEMA}.FACT_TRADE (
            symbol_key TEXT,
            exchange_key TEXT,
            ts TIMESTAMPTZ,
            trade_id BIGINT,
            price DOUBLE,
            quantity DOUBLE,
            anomaly_flag BOOLEAN,
            z_score DOUBLE
        )
    ''')
    CURSOR.execute(f'''
        CREATE TABLE IF NOT EXISTS {DB_SCHEMA}.FACT_ANOMALY (
            symbol_key TEXT,
            exchange_key TEXT,
            ts TIMESTAMPTZ,
            trade_id BIGINT,
            price DOUBLE,
            quantity DOUBLE,
            z_score DOUBLE
        )
    ''')
    CURSOR.execute(f'''
        CREATE TABLE IF NOT EXISTS {DB_SCHEMA}.AGENT_MEMORY (
            ts TIMESTAMPTZ,
            kind TEXT,
            message TEXT,
            meta JSON
        )
    ''')
    CONN.commit()

init_schema()

schema = StructType([
    StructField("event_type", StringType()),
    StructField("event_time", LongType()),
    StructField("symbol", StringType()),
    StructField("trade_id", LongType()),
    StructField("price", StringType()),
    StructField("quantity", StringType()),
    StructField("first_breaker_id", LongType()),
    StructField("last_breaker_id", LongType()),
    StructField("trade_time", LongType()),
    StructField("is_bm", BooleanType()),
])

spark = (
    SparkSession.builder
    .appName(APP_NAME)
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BROKER)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)

df = raw.selectExpr("CAST(value AS STRING) val").select(from_json(col("val"), schema).alias("d")).select("d.*")

clean = (
    df
    .withColumn("price_d", col("price").cast("double"))
    .withColumn("qty_d", col("quantity").cast("double"))
    .filter(col("price_d").isNotNull() & col("qty_d").isNotNull() & (col("qty_d") > 0) & (col("price_d") > 0))
    .withColumn("trade_ts", (col("trade_time")/1000).cast("timestamp"))
)

w = window(col("trade_ts"), "1 minute")
stats = (
    clean.groupBy(col("symbol"), w.alias("win"))
    .agg(avg("price_d").alias("avg_p"), stddev_samp("price_d").alias("std_p"))
)

joined = (
    clean
    .withWatermark("trade_ts", "10 minutes")
    .join(stats, ["symbol"])
    .withColumn("z_score", expr("(price_d - avg_p) / nullif(std_p, 0.0000001)"))
)

def foreach_batch(df, batch_id):
    if df.isEmpty():
        return
    pdf = df.select(
        "symbol", "trade_id", "price_d", "qty_d", "trade_ts", "z_score"
    ).withColumn("exchange", lit("BINANCE")).toPandas()

    sym_keys = sorted(set(pdf["symbol"].astype(str).tolist()))
    ex_keys = ["BINANCE"]
    times = pdf["trade_ts"].dropna().tolist()

    for s in sym_keys:
        try:
            CURSOR.execute(f'INSERT INTO {DB_SCHEMA}.DIM_SYMBOL (symbol_key) VALUES (?)', (s,))
        except Exception:
            pass
    for e in ex_keys:
        try:
            CURSOR.execute(f'INSERT INTO {DB_SCHEMA}.DIM_EXCHANGE (exchange_key) VALUES (?)', (e,))
        except Exception:
            pass
    for t in times:
        try:
            CURSOR.execute(f'INSERT INTO {DB_SCHEMA}.DIM_TIME (ts, date, hour, minute) VALUES (?, ?, ?, ?)',
                (t, str(t.date()), t.hour, t.minute))
        except Exception:
            pass

    for _, r in pdf.iterrows():
        z = r["z_score"]
        anomaly_flag = bool(abs(float(z)) > 3.0) if z is not None else False
        CURSOR.execute(
            f'''INSERT INTO {DB_SCHEMA}.FACT_TRADE
                (symbol_key, exchange_key, ts, trade_id, price, quantity, anomaly_flag, z_score)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)''',
            (
                str(r["symbol"]), "BINANCE", r["trade_ts"], int(r["trade_id"]),
                float(r["price_d"]), float(r["qty_d"]), anomaly_flag,
                float(z) if z is not None else None
            )
        )
        if anomaly_flag:
            CURSOR.execute(
                f'''INSERT INTO {DB_SCHEMA}.FACT_ANOMALY
                    (symbol_key, exchange_key, ts, trade_id, price, quantity, z_score)
                    VALUES (?, ?, ?, ?, ?, ?, ?)''',
                (
                    str(r["symbol"]), "BINANCE", r["trade_ts"], int(r["trade_id"]),
                    float(r["price_d"]), float(r["qty_d"]),
                    float(z)
                )
            )
    CONN.commit()

query = (
    joined.writeStream
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_DIR)
    .foreachBatch(foreach_batch)
    .start()
)

print("🚀 Streaming started. Press Ctrl+C to stop.")
query.awaitTermination()
