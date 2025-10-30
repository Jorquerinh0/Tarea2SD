import json
import time
from kafka import KafkaConsumer

# --- Configuración de Conexión ---
print("Intentando conectar a Kafka (Almacenamiento)...")
while True:
    try:
        # Consumidor: Lee de 'respuestas_validadas_persistir'
        consumidor = KafkaConsumer(
            'respuestas_validadas_persistir',
            bootstrap_servers='kafka:9092',
            auto_offset_reset='earliest',
            group_id='grupo-almacenamiento',
            # Decodificamos los mensajes de JSON
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        print("¡Consumidor de Almacenamiento conectado exitosamente!")
        break
    except Exception as e:
        print(f"Error conectando a Kafka: {e}. Reintentando en 5 segundos...")
        time.sleep(5)

# --- Lógica del Consumidor Final ---
try:
    print("Esperando respuestas validadas para 'persistir' (imprimir)...")
    for mensaje in consumidor:
        datos_finales = mensaje.value

        # Obtenemos la información relevante
        id_pregunta = datos_finales.get('pregunta_original', {}).get('id_pregunta', 'N/A')
        pregunta = datos_finales.get('pregunta_original', {}).get('pregunta', 'N/A')
        respuesta = datos_finales.get('respuesta_llm', 'N/A')
        score = datos_finales.get('score', 'N/A')
        intentos = datos_finales.get('pregunta_original', {}).get('intentos', 'N/A')

        print("\n--- Respuesta Validada Recibida ---")
        print(f"  ID Pregunta: {id_pregunta}")
        print(f"  Pregunta:    {pregunta}")
        print(f"  Respuesta:   {respuesta}")
        print(f"  Score Final: {score}")
        print(f"  Intentos:    {intentos}")
        print("-----------------------------------")
        # Aquí es donde guardarías en una BD o archivo si quisieras

except KeyboardInterrupt:
    print("Cerrando consumidor de almacenamiento...")
finally:
    consumidor.close()
