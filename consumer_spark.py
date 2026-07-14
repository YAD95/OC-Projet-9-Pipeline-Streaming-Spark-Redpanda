import os
# configuration de la mémoire 4 go au total
os.environ['PYSPARK_SUBMIT_ARGS'] = '--driver-memory 2g --executor-memory 2g pyspark-shell'


KAFKA_SERVER = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:19092')

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


# ÉTAPE 2 : CONFIGURATION ET LECTURE


print("🚀 Démarrage de la session Spark (téléchargement du connecteur Kafka en cours...)")

# 1 Initialisation de Spark

spark = SparkSession.builder \
    .appName("TicketProcessor") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()


spark.sparkContext.setLogLevel("WARN")

# 2  indication  à spark la forme des données json qu'il va recevoir
schema = StructType([
    StructField("ticket_id", IntegerType(), True),
    StructField("client_id", IntegerType(), True),
    StructField("created_at", StringType(), True),
    StructField("request", StringType(), True),
    StructField("request_type", StringType(), True),
    StructField("priority", StringType(), True)
])

# 3 Connexion à Redpanda pour lire le flux de données en continu avec variable 
df_stream = spark \
    .readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVER) \
    .option("subscribe", "client_tickets") \
    .option("startingOffsets", "earliest") \
    .load()

# Les données arrivent sous forme binaire donc  on les transforme en texte et on applique le schéma JSON.
df_parsed = df_stream.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")


#
# ÉTAPE 2 : TRANSFORMATIONS ET INSIGHTS


# 4 Ajout de l'équipe de support en fonction du type de demande
df_transformed = df_parsed.withColumn(
    "support_team",
    when(col("request_type") == "Support Technique", "Équipe Tech (Niveau 2)")
    .when(col("request_type") == "Facturation", "Équipe Finance")
    .when(col("request_type") == "Réclamation", "Équipe Qualité")
    .otherwise("Équipe Accueil (Niveau 1)")
)

# 5 Calcul des Insights (Nombre de tickets par type)
df_insights = df_transformed.groupBy("request_type").count()



# ÉTAPE 3 : EXPORT ET RÉSILIENCE


def export_insights_json(batch_df, epoch_id):
    """Callback appelée à chaque micro-batch : sauvegarde les compteurs en JSON,
    pour avoir un vrai fichier exploitable en plus de l'affichage console."""
    batch_df.coalesce(1).write.mode("overwrite").json(f"export_insights_json/batch_{epoch_id}")


print("⏳ Traitement des flux de données en cours...")

try:
    # 6 Exporter les données transformées en format Parquet (pour analyse futur )

    query_export = df_transformed.writeStream \
        .format("parquet") \
        .option("path", "export_tickets_parquet/") \
        .option("checkpointLocation", "checkpoints/tickets/") \
        .outputMode("append") \
        .start()

    # 7 Afficher les statistiques dans la console 
    query_console = df_insights.writeStream \
        .format("console") \
        .outputMode("complete") \
        .option("checkpointLocation", "checkpoints/insights_console/") \
        .start()

    # 8 Exporter aussi les insights en json pour ne pas les perdre si on redémarre
    query_insights_export = df_insights.writeStream \
        .outputMode("complete") \
        .foreachBatch(export_insights_json) \
        .option("checkpointLocation", "checkpoints/insights_export/") \
        .start()

    # on empêche le script de s'arrêter, il écoute à l'infini
    spark.streams.awaitAnyTermination()

except KeyboardInterrupt:
    print("\n🛑 Arrêt de la production de tickets.")

except Exception as e:
    # afficher l'erreur si il y'en a une 
    print(f"⚠️ Une erreur est survenue : {e}")

finally:
    # on arrête proprement tous les flux encore actifs
    for q in spark.streams.active:
        q.stop()
    print("👋 Pipeline arrêté proprement.")
