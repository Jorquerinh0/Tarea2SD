# Usamos una imagen base ligera de Python
FROM python:3.9-slim

# Establecemos el directorio de trabajo dentro del contenedor
WORKDIR /app

# Copiamos primero el archivo de requisitos
COPY requirements.txt .

# Instalamos las dependencias de Python
RUN pip install --no-cache-dir -r requirements.txt

# Copiamos el script de Python
COPY consumidor_final.py .

# Comando que se ejecutará cuando el contenedor inicie
CMD ["python", "consumidor_final.py"]
