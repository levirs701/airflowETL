Markdown
# 🚀 Airflow AWS ETL Pipeline

Este es un pipeline de ingeniería de datos (ETL) orquestado con **Apache Airflow** y ejecutado localmente mediante **Docker Compose**. El flujo automatiza la extracción de datos, realiza transformaciones cruzando múltiples conjuntos de datos utilizando **Python** y **Pandas**, y finalmente carga el resultado procesado en un bucket de **Amazon S3**.

---

## 🛠️ Arquitectura y Tecnologías
*   **Orquestador:** Apache Airflow (corriendo sobre Docker).
*   **Procesamiento:** Python & Pandas (limpieza de datos, merge de tablas y transformaciones).
*   **Almacenamiento en la Nube:** Amazon S3 (Data Lake final).
*   **Contenerización:** Docker & Docker Compose (para garantizar la portabilidad y fácil despliegue).

---

## 📐 Flujo del DAG (Pipeline)
El DAG en Airflow consta de las siguientes tareas secuenciales:

1.  **`start`**: Tarea de inicio que verifica que los recursos estén listos.
2.  **`extract_data`**: Descarga o lee las tablas base desde la fuente local/nube.
3.  **`transform_data`**: Cruza las tablas (merge/join), limpia registros nulos y genera las métricas deseadas en memoria.
4.  **`upload_to_s3`**: Conecta con AWS mediante `boto3` (o un AWS Connection en Airflow) y sube el archivo resultante en formato comprimido al bucket de S3.

---

## 🚀 Cómo Ejecutar este Proyecto Localmente

### 1. Requisitos Previos
Asegúrate de tener instalado en tu máquina:
*   [Docker Desktop](https://www.docker.com/products/docker-desktop/)
*   Docker Compose

### 2. Configurar las credenciales de AWS
Para que Airflow pueda conectarse a tu S3 sin exponer tus claves en el código, configuramos variables de entorno. 

Crea un archivo `.env` en la raíz de este proyecto (al mismo nivel de tu `docker-compose.yaml`) y añade:
```env
AWS_ACCESS_KEY_ID=tu_access_key
AWS_SECRET_ACCESS_KEY=tu_secret_key
AWS_DEFAULT_REGION=tu_region_aws
BUCKET_NAME=tu_bucket_de_s3
