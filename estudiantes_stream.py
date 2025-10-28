from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType
import time

BOOTSTRAP = "localhost:9092"
TOPIC = "estudiantes"
DISPLAY_SECS = 25            
TRIGGER_SECS = "8 seconds"   

# ===== Esquema =====
schema = StructType([
    StructField("d_año", StringType(), True),
    StructField("d_muni", StringType(), True),
    StructField("d_nommuni", StringType(), True),
    StructField("d_genero", StringType(), True),
    StructField("d_grado", StringType(), True),
    StructField("d_tipo", StringType(), True),
    StructField("d_discapa", StringType(), True)
])

# ===== Spark =====
spark = (SparkSession.builder
         .appName("Analisis_Estudiantes_Pausado")
         .config("spark.sql.adaptive.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")   # silencio INFO/WARN

# ===== Kafka JSON  columnas =====
raw = (spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", BOOTSTRAP)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .option("failOnDataLoss", "false")
       .option("maxOffsetsPerTrigger", 5000)  # evita explosiones de datos por micro-lote
       .load())

json_df = raw.selectExpr("CAST(value AS STRING) as json")
data = json_df.select(from_json(col("json"), schema).alias("d")).select("d.*")

# ===== Análisis =====
por_muni   = data.groupBy("d_nommuni").count().withColumnRenamed("count", "total")
por_genero = data.groupBy("d_genero").count().withColumnRenamed("count", "total")
por_grado  = data.groupBy("d_grado").count().withColumnRenamed("count", "total")
por_tipo   = data.groupBy("d_tipo").count().withColumnRenamed("count", "total")
por_disc   = data.groupBy("d_discapa").count().withColumnRenamed("count", "total")

def mostrar(df, titulo, ckpt):
    print(f"\n================ {titulo} ================\n")
    q = (df.writeStream
         .format("console")
         .outputMode("complete")
         .option("truncate", "false")
         .option("numRows", 200)
         .option("checkpointLocation", ckpt)
         .trigger(processingTime=TRIGGER_SECS)
         .start())
    time.sleep(DISPLAY_SECS)
    q.stop()

# ===== Secuencia de tablas) =====
mostrar(por_muni,   "Total por municipio",   "/tmp/checkpoints/muni")
mostrar(por_genero, "Total por género",      "/tmp/checkpoints/genero")
mostrar(por_grado,  "Total por grado",       "/tmp/checkpoints/grado")
mostrar(por_tipo,   "Total por tipo étnico", "/tmp/checkpoints/tipo")
mostrar(por_disc,   "Total por discapacidad","/tmp/checkpoints/discapa")

print("Listo.")