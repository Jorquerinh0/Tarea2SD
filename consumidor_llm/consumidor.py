import json
import time
import random
from kafka import KafkaConsumer, KafkaProducer

# --- Configuración de Conexión ---
# Bucle para asegurar la conexión antes de empezar
print("Intentando conectar a Kafka...")
while True:
    try:
        # Consumidor: Lee de 'preguntas_nuevas'
        consumidor = KafkaConsumer(
            'preguntas_nuevas',
            bootstrap_servers='kafka:9092',
            auto_offset_reset='earliest',
            group_id='consumidores-llm',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )
        
        # Productor: Lo usaremos para enviar los resultados a otros tópicos
        productor = KafkaProducer(
            bootstrap_servers='kafka:9092',
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        
        print("¡Consumidor y Productor conectados exitosamente!")
        break
        
    except Exception as e:
        print(f"Error conectando a Kafka: {e}. Reintentando en 5 segundos...")
        time.sleep(5)

# --- Lógica del Consumidor ---
try:
    for mensaje in consumidor:
        pregunta_data = mensaje.value
        print(f"\n[Consumidor-LLM] Pregunta recibida: {pregunta_data}")

        # --- SIMULACIÓN DE LLAMADA A API EXTERNA ---
        time.sleep(random.randint(1, 3))
        
        resultado_simulado = random.choices(
            ['exito', 'error_sobrecarga', 'error_cuota'], 
            weights=[0.70, 0.15, 0.15], 
            k=1
        )[0]
        
        # --- Gestión de Resultados (CON PARCHE) ---
        if resultado_simulado == 'exito':
            # --- PARCHE ACTIVADO ---
            print("[Consumidor-LLM] -> Éxito (PATCH). Enviando DIRECTO a almacenamiento.")
            respuesta_llm = "Esta es una respuesta generada por el LLM ( parcheada )."
            # Volvemos a score aleatorio para simular datos variados para almacenamiento
            score_simulado = round(random.uniform(0.1, 1.0), 2) 
            
            # Aseguramos que 'intentos' exista (simulamos 1 intento)
            if 'intentos' not in pregunta_data:
                 pregunta_data['intentos'] = 1

            mensaje_final = {
                'pregunta_original': pregunta_data,
                'respuesta_llm': respuesta_llm,
                'score': score_simulado 
                # El score ahora es solo informativo, no se usa para filtrar aquí
            }
            
            # Enviamos DIRECTO al tópico final, saltando Spark
            productor.send('respuestas_validadas_persistir', value=mensaje_final)
            # --- FIN DEL PARCHE ---
            
        else: # Los errores siguen yendo a reintentos como antes
            print(f"[Consumidor-LLM] -> Fallo: {resultado_simulado}. Enviando a reintentos.")
            
            # Aseguramos que 'intentos' exista antes de enviarlo
            if 'intentos' not in pregunta_data:
                 pregunta_data['intentos'] = 0 # O 1 si prefieres

            mensaje_reintento = {
                'pregunta_original': pregunta_data,
                'tipo_error': resultado_simulado,
                # El contador de intentos real lo manejaría Spark, aquí solo lo pasamos
                'intentos_actuales': pregunta_data.get('intentos', 0) 
            }
            productor.send('preguntas_reintento_llm', value=mensaje_reintento)

        productor.flush()

except KeyboardInterrupt:
    print("Cerrando consumidor y productor...")
finally:
    consumidor.close()
    productor.close()
