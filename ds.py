from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import ArrayType, DoubleType, StructType, StringType
from shapely.geometry import Point, Polygon
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

sur = Polygon([
    [
              -79.87340188644872,
              -2.281353097862791
            ],
            [
              -79.87503212867264,
              -2.2714134582702457
            ],
            [
              -79.8668220709781,
              -2.2590033651934363
            ],
            [
              -79.87575737143666,
              -2.248459709232506
            ],
            [
              -79.88622423778295,
              -2.226072413422031
            ],
            [
              -79.88229564640238,
              -2.2018277284414154
            ],
            [
              -79.9606119286737,
              -2.2098691339012646
            ],
            [
              -79.95738388967172,
              -2.2228672900496633
            ],
            [
              -79.92584418305478,
              -2.247178119319585
            ],
            [
              -79.92725876253346,
              -2.2642147406959054
            ],
            [
              -79.91408212302683,
              -2.280915949068799
            ],
            [
              -79.89784349358676,
              -2.287935286632205
            ],
            [
              -79.87708525596564,
              -2.2839475822573974
            ],
            [
              -79.87340188644872,
              -2.281353097862791
            ]
])
centro = Polygon([
     [
              -79.96081499823265,
              -2.209950329228704
            ],
            [
              -79.88439666689553,
              -2.2018163551132375
            ],
            [
              -79.8721940667581,
              -2.180286241684655
            ],
            [
              -79.8760884992834,
              -2.1608328082292303
            ],
            [
              -79.87720189281794,
              -2.1482478130231897
            ],
            [
              -79.97764831678971,
              -2.17808783447164
            ],
            [
              -79.96883325121787,
              -2.1891451031195004
            ],
            [
              -79.96081499823265,
              -2.209950329228704
            ]
])
norte = Polygon([
    [
              -80.0212318794942,
              -2.114678448816349
            ],
            [
              -80.01720908000574,
              -2.1349763233824035
            ],
            [
              -79.98610648915174,
              -2.1668607746281623
            ],
            [
              -79.97849414875593,
              -2.1781968700684757
            ],
            [
              -79.8769886783677,
              -2.1485642771660167
            ],
            [
              -79.88000876668741,
              -2.135882786720586
            ],
            [
              -79.87879451307788,
              -2.1212742431782488
            ],
            [
              -79.87977797679221,
              -2.1136598159815776
            ],
            [
              -79.88778055690672,
              -2.098349195133153
            ],
            [
              -79.89343441278028,
              -2.087896729764708
            ],
            [
              -79.89474043376433,
              -2.079120035312897
            ],
            [
              -79.89203672012043,
              -2.0667281532637105
            ],
            [
              -79.90084909847921,
              -2.0611599685757653
            ],
            [
              -79.93184498736846,
              -2.0677360558583047
            ],
            [
              -79.95322310771425,
              -2.070226408204377
            ],
            [
              -79.96855258166146,
              -2.0740843517460092
            ],
            [
              -79.9928591439459,
              -2.0830585681279246
            ],
            [
              -80.0212318794942,
              -2.114678448816349
            ]
])
sambo = Polygon([
     [
              -79.86590640644653,
              -2.159404090797267
            ],
            [
              -79.85635128889318,
              -2.1472933110727723
            ],
            [
              -79.85611570483297,
              -2.141036293462321
            ],
            [
              -79.85746864600915,
              -2.134920526653204
            ],
            [
              -79.86000969105042,
              -2.1289827668596075
            ],
            [
              -79.86200866824967,
              -2.123379342740236
            ],
            [
              -79.86419841011812,
              -2.120806902103908
            ],
            [
              -79.8562299120896,
              -2.1169845567894896
            ],
            [
              -79.85447891467955,
              -2.110417623526672
            ],
            [
              -79.85559013240153,
              -2.104702996284985
            ],
            [
              -79.85596041348018,
              -2.0923372508721343
            ],
            [
              -79.85190095617543,
              -2.0793089783954173
            ],
            [
              -79.8454840216132,
              -2.0790565292654293
            ],
            [
              -79.8402342316236,
              -2.0806331050567337
            ],
            [
              -79.83584304407653,
              -2.082300246764021
            ],
            [
              -79.83077569596986,
              -2.081417598649267
            ],
            [
              -79.82526417615192,
              -2.0792229143535224
            ],
            [
              -79.81818915728714,
              -2.0693392812361253
            ],
            [
              -79.83196390148424,
              -2.0499690315089083
            ],
            [
              -79.84101765839692,
              -2.0426852602316643
            ],
            [
              -79.85522850365307,
              -2.0483461205414244
            ],
            [
              -79.86636740491235,
              -2.059095170301532
            ],
            [
              -79.88660393229624,
              -2.065219294580615
            ],
            [
              -79.88972138190626,
              -2.068397597470266
            ],
            [
              -79.89204487582866,
              -2.0712482340384923
            ],
            [
              -79.89094708122119,
              -2.0784594022878053
            ],
            [
              -79.88978072040493,
              -2.0846045721950475
            ],
            [
              -79.88834296153182,
              -2.088475922595677
            ],
            [
              -79.88550971750284,
              -2.0931451694533223
            ],
            [
              -79.88153252704927,
              -2.09798383442336
            ],
            [
              -79.8786574680221,
              -2.105211294522121
            ],
            [
              -79.87172668825428,
              -2.1170706658791687
            ],
            [
              -79.87387105077653,
              -2.12401090747926
            ],
            [
              -79.87453634806565,
              -2.1313616198386427
            ],
            [
              -79.8733373934585,
              -2.138508914138029
            ],
            [
              -79.87183545359593,
              -2.144183322526999
            ],
            [
              -79.87139068617684,
              -2.149794397804442
            ],
            [
              -79.86590640644653,
              -2.159404090797267
            ]
])

poligonos = [
    ("Norte", norte),
    ("Sur", sur),
    ("Centro", centro),
    ("Sambo", sambo)
]

HDFS_DIR_CRIMES = "hdfs://localhost:9000/crimes_stream"  
CHK_DIR_CRIMES  = "hdfs://localhost:9000/_chk/crimes_stream"
HDFS_DIR_ZONES = "hdfs://localhost:9000/count_crime"  
CHK_COUNT_CRIME = "hdfs://localhost:9000/_chk/count_crime"
COUNT_TMP_DIR = "hdfs://localhost:9000/_tmp"
COUNT_FILE = f"{HDFS_DIR_ZONES}/count_crime.csv"
console_chk = "hdfs://localhost:9000/_chk/console_counts"

SECTORES_VALIDOS = {"norte", "sur", "centro", "samborondon"}

def obtener_sector(lon, lat):
    if lon is None or lat is None:
        return None
    punto = Point(lon, lat)
    for nombre, poly in poligonos:
        if poly.contains(punto):
            return nombre
    return "Fuera de sectores"  # por si no está en ningún polígono
  
def _norm_sector(s: str):
    if s is None:
        return None
    s = s.strip().lower()
    if s == "sambo":
        return "samborondon"
    if s == "fuera de sectores" or s == "":
        return None
    return s
  
def update_counts(batch_df, batch_id: int):
    sc = batch_df.sparkSession.sparkContext
    jvm = sc._jvm
    hconf = sc._jsc.hadoopConfiguration()
    fs = jvm.org.apache.hadoop.fs.FileSystem.get(hconf)
    Path = jvm.org.apache.hadoop.fs.Path

    fs.mkdirs(Path(HDFS_DIR_ZONES))
    tmpFile   = Path(f"{HDFS_DIR_ZONES}/.count_crime_{batch_id}.csv")
    finalPath = Path(COUNT_FILE)
    
    lote_rdd = (
        batch_df.select("sector").rdd
        .map(lambda r: r["sector"])
        .map(_norm_sector)
        .filter(lambda s: s is not None and s in SECTORES_VALIDOS)
        .map(lambda s: (s, 1))
        .reduceByKey(lambda a, b: a + b)
    )
    
    def _parse_line(line: str):
        try:
            k, v = line.split(",", 1)
            return (k.strip().lower(), int(v))
        except Exception:
            return None

    if fs.exists(finalPath):
        exist_rdd = (
            sc.textFile(COUNT_FILE)
            .map(lambda line: line.strip())
            .filter(lambda s: s and "," in s)
            .map(_parse_line)
            .filter(lambda kv: kv is not None and kv[0] in SECTORES_VALIDOS)
        )
    else:
        exist_rdd = sc.emptyRDD()

    acumulado_rdd = (
        lote_rdd.union(exist_rdd)
        .reduceByKey(lambda a, b: a + b)
        .collect()
    )

    filas = []
    for k, v in sorted(acumulado_rdd, key=lambda kv: kv[0]):
        filas.append(f"{k},{v}")
        
    data = ("\n".join(filas) + "\n").encode("utf-8")
    
    out = fs.create(tmpFile, True)   
    out.write(bytearray(data))       
    out.close()
    
    if fs.exists(finalPath):
        fs.delete(finalPath, True)
    fs.rename(tmpFile, finalPath)


udf_sector = udf(obtener_sector, StringType())

spark = (
  SparkSession.builder
    .appName("KafkaStructuredExample")
    .config("spark.python.worker.faulthandler.enabled", "true")
    .config("spark.sql.execution.pyspark.udf.faulthandler.enabled", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

json_schema = StructType() \
    .add("name", StringType()) \
    .add("last_name", StringType()) \
    .add("id", StringType()) \
    .add("type_of_crime", StringType()) \
    .add("position", ArrayType(DoubleType())) \
    .add("timestamp", StringType()) \

df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("startingOffsets", "latest") \
    .option("subscribe", "sicariato,asesinato,robo,secuestro,estafa,extorsion") \
    .load()

df_string = (df.selectExpr("CAST(value AS STRING) AS value", "topic")
    .withColumn("json", from_json(col("value"), json_schema))
    .withColumn("longitude", col("json.position")[0])
    .withColumn("latitude",  col("json.position")[1])
    .withColumn("sector", udf_sector(col("longitude"), col("latitude")))
    .select(
        col("json.name").alias("name"),
        col("json.last_name").alias("last_name"),
        col("json.id").alias("id"),
        col("json.type_of_crime").alias("type_of_crime"),
        col("json.position").alias("position"),
        col("json.timestamp").alias("timestamp"),
        col("sector"),
        col("topic")
    )
)


def write_events(batch_df, batch_id: int):
    (batch_df
        .coalesce(1)            
        .write
        .mode("append")       
        .json(HDFS_DIR_CRIMES))

events_query = (df_string.writeStream
    .outputMode("append")
    .foreachBatch(write_events)
    .option("checkpointLocation", CHK_DIR_CRIMES)
    .start())

counts_query = (
    df_string.writeStream
    .outputMode("append")  
    .foreachBatch(update_counts)
    .option("checkpointLocation", CHK_COUNT_CRIME)
    .start()
)

count_topic = df_string.groupBy("sector", "topic").count()

# Muestra en consola
query = count_topic.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .option("numRows", 100) \
    .option("checkpointLocation", console_chk) \
    .start()
    # .option("checkpointLocation", "/tmp/spark_checkpoint") \
    

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    for q in spark.streams.active:
        q.stop()

