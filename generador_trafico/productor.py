import json
import time
from faker import Faker
from kafka import KafkaProducer

# Inicializamos Faker para generar datos falsos
fake = Faker()

# Inicializamos el Productor de Kafka
# Se conecta a 'kafka:9092' (el nombre del servicio en docker-compose)
productor = None
while productor is None:
    try:
        productor = KafkaProducer(
            bootstrap_servers='kafka:9092',
            # Codificamos los mensajes como JSON
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
    except Exception as e:
        print(f"Error conectando a Kafka: {e}. Reintentando en 5 segundos...")
        time.sleep(5)

print("¡Productor de Kafka conectado exitosamente!")
msg_id = 1

try:
    while True:
        # Generamos una pregunta falsa
        pregunta_texto = fake.sentence(nb_words=10)
        
        # Creamos el mensaje
        mensaje = {
            'id_pregunta': msg_id,
            'pregunta': pregunta_texto.replace('.', '?') # Reemplaza el punto por '?'
        }
        
        # Enviamos el mensaje al tópico 'preguntas_nuevas'
        print(f"Enviando mensaje: {mensaje}")
        productor.send('preguntas_nuevas', value=mensaje)
        
        # Flush para asegurar que se envíe
        productor.flush()
        
        msg_id += 1
        time.sleep(5) # Esperamos 5 segundos

except KeyboardInterrupt:
    print("Cerrando productor...")
finally:
    productor.close()
