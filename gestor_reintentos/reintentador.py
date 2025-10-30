import json
import time
from kafka import KafkaConsumer, KafkaProducer

# --- Configuración de Conexión ---
print("Intentando conectar a Kafka (Gestor de Reintentos)...")
while True:
    try:
        # Consumidor: Lee de 'preguntas_reintento_llm'
        consumidor = KafkaConsumer(
            'preguntas_reintento_llm',
            bootstrap_servers='kafka:9092',
            auto_offset_reset='earliest',
            group_id='gestores-de-reintento',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # Productor: Lo usaremos para reenviar las preguntas a 'preguntas_nuevas'
        productor = KafkaProducer(
            bootstrap_servers='kafka:9092',
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        print("¡Gestor de Reintentos conectado exitosamente!")
        break
        
    except Exception as e:
        print(f"Error conectando a Kafka: {e}. Reintentando en 5 segundos...")
        time.sleep(5)

# --- Lógica del Consumidor de Reintentos ---
RETRY_DELAY_SECONDS = 10 # Estrategia de reintento retardado (10 segundos)

try:
    for mensaje in consumidor:
        datos_error = mensaje.value
        pregunta_original = datos_error['pregunta_original']
        tipo_error = datos_error['tipo_error']
        
        print(f"\n[Gestor-Reintentos] Error recibido: {tipo_error}")
        print(f"  -> Pregunta: {pregunta_original['pregunta']}")
        print(f"  -> Esperando {RETRY_DELAY_SECONDS} segundos para reintentar...")
        
        # Implementamos la estrategia de reintento retardado
        time.sleep(RETRY_DELAY_SECONDS)
        
        print(f"  -> Re-enviando pregunta a 'preguntas_nuevas'...")
        
        # Enviamos la pregunta ORIGINAL de vuelta al tópico inicial
        productor.send('preguntas_nuevas', value=pregunta_original)
        productor.flush()

except KeyboardInterrupt:
    print("Cerrando gestor de reintentos...")
finally:
    consumidor.close()
    productor.close()
