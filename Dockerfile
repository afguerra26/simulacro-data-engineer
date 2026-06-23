FROM apache/airflow:2.10.5

# Copiamos el archivo de dependencias primero (aprovecha la caché de Docker:
# si requirements.txt no cambia, Docker no reinstala nada en el próximo build)
COPY requirements.txt /requirements.txt

# Airflow recomienda instalar paquetes como el usuario "airflow", no como root
USER airflow

RUN pip install --no-cache-dir -r /requirements.txt
