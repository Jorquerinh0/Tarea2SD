import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, when, lit
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType

# Define el umbral de score (puedes ajustarlo)
UMBRAL_SCORE = 0.5
MAX_REINTENTOS = 3 # Límite para evitar bucles infinitos

def main():
    spark = SparkSession \
        .builder \
        .appName("ProcesamientoRespuestasLLM") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR") 

    print("PySpark Job iniciado. Intentando leer de Kafka...")

    # --- 1. Leer del tópico 'respuestas_exitosas' ---
    try:
        df_kafka = spark \
            .readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", "kafka:9092") \
            .option("subscribe", "respuestas_exitosas") \
            .load()

        print(">>> Stream de Kafka leído exitosamente. Schema:")
        df_kafka.printSchema()

        # --- NUEVO DEBUG: Escribir datos crudos a consola ---
        print(">>> Iniciando stream de debug para datos crudos de Kafka...")
        query_debug_raw = df_kafka \
            .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)") \
            .writeStream \
            .outputMode("append") \
            .format("console") \
            .option("truncate", "false") \
            .option("numRows", 5) \
            .start()
        print(">>> Stream de debug para datos crudos iniciado.")
        # --- FIN NUEVO DEBUG ---

    except Exception as e:
        print(f"!!!!!! ERROR AL LEER DE KAFKA: {e}")
        spark.stop()
        return

    # --- 2. Parsear el JSON ---
    schema = StructType([
        StructField("pregunta_original", StructType([
            StructField("id_pregunta", IntegerType()),
            StructField("pregunta", StringType()),
            StructField("intentos", IntegerType(), True) 
        ])),
        StructField("respuesta_llm", StringType()),
        StructField("score", FloatType())
    ])

    df_parsed = df_kafka.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")

    print(">>> JSON parseado exitosamente. Schema después de parsear:")
    df_parsed.printSchema()

    # --- 3. Aplicar la lógica de Score y Decisión ---
    df_with_attempts = df_parsed.withColumn(
        "pregunta_original",
        col("pregunta_original").withField(
            "intentos",
            when(col("pregunta_original.intentos").isNull(), lit(1))
            .otherwise(col("pregunta_original.intentos"))
        )
    )

    df_buenos = df_with_attempts.filter( (col("score") >= UMBRAL_SCORE) | (col("pregunta_original.intentos") >= MAX_REINTENTOS) )
    df_malos = df_with_attempts.filter( (col("score") < UMBRAL_SCORE) & (col("pregunta_original.intentos") < MAX_REINTENTOS) )

    # --- DEBUG: Escribir df_buenos a la consola ---
    print(">>> Iniciando stream de debug para df_buenos (parseados y filtrados)...")
    query_debug_buenos = df_buenos \
        .writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", "false") \
        .option("numRows", 10) \
        .start()
    print(">>> Stream de debug para df_buenos (parseados y filtrados) iniciado.")
    # --- FIN DEBUG ---

    # --- 4. Escribir los resultados a Kafka ---
    print(">>> Iniciando stream de escritura a Kafka para df_buenos...")
    query_buenos = df_buenos \
        .selectExpr("to_json(struct(*)) AS value") \
        .writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("topic", "respuestas_validadas_persistir") \
        .option("checkpointLocation", "/opt/spark/work-dir/data/checkpoints/buenos") \
        .start()
    print(">>> Stream de escritura a Kafka para df_buenos iniciado.")
    
    df_malos_reinyectar = df_malos \
       .withColumn(
           "pregunta_original",
           col("pregunta_original").withField(
               "intentos", col("pregunta_original.intentos") + 1
            )
        ) \
       .select(col("pregunta_original").alias("value")) \
       .selectExpr("to_json(struct(value.*)) AS value")

    print(">>> Iniciando stream de escritura a Kafka para df_malos...")
    query_malos = df_malos_reinyectar \
        .writeStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka:9092") \
        .option("topic", "preguntas_nuevas") \
        .option("checkpointLocation", "/opt/spark/work-dir/data/checkpoints/malos") \
        .start()
    print(">>> Stream de escritura a Kafka para df_malos iniciado.")

    print("Streams de salida iniciados. Esperando terminación...")
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()
