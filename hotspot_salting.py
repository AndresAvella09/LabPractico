from pyspark.sql import SparkSession
from pyspark.sql.functions import col, concat, lit, rand, split, when

spark = SparkSession.builder.appName("HotSpotDemo").getOrCreate()
sc = spark.sparkContext

# Generar 10M registros con 40% para "viral_user"
df = spark.range(0, 10_000_000).withColumn("user_id",
                                           when(col("id") < 4_000_000, "viral_user").otherwise(concat(lit("user_"), col("id").cast("string"))))

# SIN SALTINF (lento - mostrar en Spark UI)
print("===Ejecutando sin salting===")
result_bad = df.groupBy("user_id").count()
sc.setLocalProperty("spark.job.description", "SIN SALTING: groupBy(user_id).count")
result_bad.count()  # Acción para ejecutar la consulta

# CON SALTING (rápido - mostrar en Spark UI)
print("===Ejecutando con salting===")
df_salted = df.withColumn("salted_key",
                          when(col("user_id") == "viral_user",
                               concat(col("user_id"), lit("_"), (rand() * 10).cast("int")))
                            .otherwise(col("user_id")))

temp = df_salted.groupBy("salted_key").count()
final = temp.withColumn("user_id",
                        split(col("salted_key"), "_")[0]) \
                        .groupBy("user_id").sum("count")

sc.setLocalProperty("spark.job.description", "CON SALTING: groupBy(salted_key).count + groupBy(user_id).sum")
final.show()  # Acción para ejecutar la consulta

sc.setLocalProperty("spark.job.description", None)
spark.stop()