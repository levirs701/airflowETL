# Usa siempre el prefijo 'apache/' para la imagen oficial
FROM apache/airflow:3.1.8

# Copia tu archivo de requisitos al contenedor
COPY requirements.txt /requirements.txt

# Actualiza pip e instala las librerías
# Se recomienda --user para evitar conflictos con el sistema de la imagen
RUN pip install --user --upgrade pip && \
    pip install --no-cache-dir --user -r /requirements.txt
