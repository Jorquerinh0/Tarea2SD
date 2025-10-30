Sistemas Distribuidos - Tarea 2: Pipeline Asíncrono P&R

Este proyecto implementa un pipeline de datos asíncrono para procesar preguntas y respuestas. Utiliza Apache Kafka como bus de mensajes y Apache Spark Streaming como motor de procesamiento.

El sistema maneja la generación de preguntas, la interacción con un LLM, gestiona reintentos para fallos y finalmente almacena los resultados validados.

---
Componentes del Sistema
---

Este proyecto está orquestado por docker-compose.yml e incluye los siguientes servicios:

Infraestructura:
- zookeeper: Coordinador para Kafka.
- kafka: Bus de mensajes.
- spark-master: Nodo "cerebro" del clúster Spark.
- spark-worker: Nodo "músculo" del clúster Spark.

Servicios de Aplicación (Python):
- generador-trafico: Crea preguntas y las envía al tópico preguntas_nuevas.
- consumidor-llm: Simula la llamada a un LLM. Lee de preguntas_nuevas y envía éxitos a respuestas_exitosas o fallos a preguntas_reintento_llm.
- gestor-reintentos: Lee de preguntas_reintento_llm, espera 10 segundos y re-publica en preguntas_nuevas.
- almacenamiento: Lee del tópico final respuestas_validadas_persistir e imprime los resultados en la consola.

Procesador de Flujos (PySpark):
- spark_apps/job.py: El script de Spark que lee de respuestas_exitosas, filtra por score, y envía los resultados a respuestas_validadas_persistir (buenos) o de vuelta a preguntas_nuevas (malos).

---
Requisitos Previos
---

- Docker
- Docker Compose

---
Instrucciones de Ejecución
---

Sigue estos pasos desde la carpeta raíz del proyecto en tu terminal.

1. Construir y Levantar los Servicios

   # Construye las imágenes de los servicios Python
   docker compose build

   # Levanta todos los servicios en segundo plano
   docker compose up -d

   Espera 1-2 minutos para que Kafka y Spark se inicien completamente.

2. Crear los Tópicos de Kafka

   Esto es obligatorio cada vez que inicias los contenedores después de un 'down'.

   # Entrar al contenedor de Kafka
   docker compose exec kafka sh

   # (Dentro del contenedor) Ejecutar uno por uno:
   kafka-topics.sh --create --topic preguntas_nuevas --zookeeper zookeeper:2181 --replication-factor 1 --partitions 1
   kafka-topics.sh --create --topic respuestas_exitosas --zookeeper zookeeper:2181 --replication-factor 1 --partitions 1
   kafka-topics.sh --create --topic respuestas_validadas_persistir --zookeeper zookeeper:2181 --replication-factor 1 --partitions 1
   kafka-topics.sh --create --topic preguntas_reintento_llm --zookeeper zookeeper:2181 --replication-factor 1 --partitions 1
   exit

3. Lanzar el Trabajo de Spark

   Una vez que los tópicos estén creados, ejecuta el script de PySpark:

   docker compose exec spark-master /opt/spark/bin/spark-submit \
     --master spark://spark-master:7077 \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
     --conf spark.jars.ivy=/tmp/.ivy2 \
     --conf spark.driver.host=spark_master \
     /opt/spark/work-dir/apps/job.py

   Deja este comando corriendo en un terminal. Empezará a procesar los mensajes.

---
Verificación
---

- Spark UI: Puedes ver el estado del clúster y del job en http://localhost:8080
- Logs del Almacenamiento: Para ver los resultados finales que han sido procesados y validados, abre otro terminal y ejecuta:
    docker compose logs -f almacenamiento
- Logs de otros servicios: Puedes inspeccionar cualquier otro servicio de la misma manera (ej. docker compose logs -f generador-trafico).

---
Detener el Sistema
---

Para detener y eliminar todos los contenedores:
docker compose down
