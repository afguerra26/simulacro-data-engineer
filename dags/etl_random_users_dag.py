"""
DAG: etl_random_users
Descripción: Extrae 1000 usuarios desde randomuser.me, los transforma con
             pandas y los carga en PostgreSQL (base de negocio 'usuarios_random').

Conexión usada: 'postgres_destino' (inyectada vía variable de entorno
AIRFLOW_CONN_POSTGRES_DESTINO en docker-compose.yml — no requiere configuración
manual en la UI).

Flujo: crear_tabla -> extract -> transform -> load -> save_local -> notify
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import logging

# ─────────────────────────────────────────────
# CONFIGURACIÓN
# ─────────────────────────────────────────────
POSTGRES_CONN_ID = "postgres_destino"
TARGET_TABLE = "usuarios_crm"
LOCAL_DATA_PATH = "/opt/airflow/data"
TOTAL_USERS = 1000
RESULTS_PER_CALL = 500

default_args = {
    "owner": "andres",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "email_on_failure": False,
}


# ─────────────────────────────────────────────
# TAREA 0 — CREAR TABLA (si no existe)
# ─────────────────────────────────────────────
def crear_tabla(**context):
    """
    Se conecta a la base de negocio y crea la tabla destino si no existe.
    Separada de 'load' a propósito: si algo falla creando la tabla,
    lo vemos aislado en la UI en vez de mezclado con la inserción de datos.
    """
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
            id                   SERIAL PRIMARY KEY,
            uuid                 VARCHAR(50)  UNIQUE NOT NULL,
            nombre               VARCHAR(100),
            apellido             VARCHAR(100),
            genero               VARCHAR(10),
            email                VARCHAR(150),
            telefono             VARCHAR(50),
            ciudad               VARCHAR(100),
            pais                 VARCHAR(100),
            codigo_postal        VARCHAR(20),
            fecha_nacimiento     DATE,
            edad                 INTEGER,
            foto_url             TEXT,
            fecha_registro_api   DATE,
            segmento_edad        VARCHAR(20),
            fecha_procesamiento  TIMESTAMP
        );
    """
    hook.run(create_table_sql)
    logging.info(f"✅ Tabla '{TARGET_TABLE}' lista (creada o ya existía).")


# ─────────────────────────────────────────────
# TAREA 1 — EXTRACT
# ─────────────────────────────────────────────
def extract(**context):
    """
    Llama a randomuser.me en lotes de 500 hasta completar TOTAL_USERS.
    Guarda la lista cruda en XCom.
    """
    import requests

    logging.info(f"Iniciando extracción de {TOTAL_USERS} usuarios...")
    all_users = []
    calls_needed = TOTAL_USERS // RESULTS_PER_CALL

    for i in range(calls_needed):
        url = f"https://randomuser.me/api/?results={RESULTS_PER_CALL}&seed=etl_airflow_{i}"
        response = requests.get(url, timeout=30)
        response.raise_for_status()
        batch = response.json()["results"]
        all_users.extend(batch)
        logging.info(f"  Lote {i + 1}/{calls_needed} — {len(batch)} usuarios obtenidos")

    logging.info(f"Extracción completa: {len(all_users)} usuarios en total.")
    context["ti"].xcom_push(key="raw_users", value=all_users)


# ─────────────────────────────────────────────
# TAREA 2 — TRANSFORM
# ─────────────────────────────────────────────
def transform(**context):
    """
    Aplana el JSON anidado, limpia y enriquece los datos con pandas.
    """
    import pandas as pd

    raw_users = context["ti"].xcom_pull(key="raw_users", task_ids="extract")
    logging.info(f"Transformando {len(raw_users)} usuarios...")

    records = []
    for u in raw_users:
        records.append({
            "uuid": u["login"]["uuid"],
            "nombre": u["name"]["first"],
            "apellido": u["name"]["last"],
            "genero": u["gender"],
            "email": u["email"],
            "telefono": u["phone"],
            "ciudad": u["location"]["city"],
            "pais": u["location"]["country"],
            "codigo_postal": str(u["location"]["postcode"]),
            "fecha_nacimiento": u["dob"]["date"][:10],
            "edad": u["dob"]["age"],
            "foto_url": u["picture"]["large"],
            "fecha_registro_api": u["registered"]["date"][:10],
        })

    df = pd.DataFrame(records)
    logging.info(f"Shape inicial: {df.shape}")

    # ── Transformaciones de calidad ──
    df["nombre"] = df["nombre"].str.strip().str.title()
    df["apellido"] = df["apellido"].str.strip().str.title()
    df["email"] = df["email"].str.lower().str.strip()
    df = df[df["email"].str.contains(r"^[^@]+@[^@]+\.[^@]+$", na=False)]
    df = df.drop_duplicates(subset=["uuid"])
    df = df.dropna(subset=["uuid", "email", "nombre"])

    def segmento_edad(edad):
        if edad < 25:
            return "Joven"
        elif edad < 45:
            return "Adulto"
        elif edad < 65:
            return "Maduro"
        else:
            return "Senior"

    df["segmento_edad"] = df["edad"].apply(segmento_edad)
    df["fecha_procesamiento"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    logging.info(f"Shape final tras transformaciones: {df.shape}")
    logging.info(f"Segmentos:\n{df['segmento_edad'].value_counts().to_string()}")

    context["ti"].xcom_push(key="clean_users", value=df.to_dict(orient="records"))


# ─────────────────────────────────────────────
# TAREA 3 — LOAD (la tarea que antes estaba comentada)
# ─────────────────────────────────────────────
def load(**context):
    """
    Inserta los usuarios limpios en PostgreSQL usando upsert
    (INSERT ... ON CONFLICT DO UPDATE) para que correr el DAG
    varias veces no duplique registros.
    """
    clean_users = context["ti"].xcom_pull(key="clean_users", task_ids="transform")
    logging.info(f"Cargando {len(clean_users)} usuarios en PostgreSQL...")

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)

    insert_sql = f"""
        INSERT INTO {TARGET_TABLE} (
            uuid, nombre, apellido, genero, email, telefono,
            ciudad, pais, codigo_postal, fecha_nacimiento, edad,
            foto_url, fecha_registro_api, segmento_edad, fecha_procesamiento
        ) VALUES (
            %(uuid)s, %(nombre)s, %(apellido)s, %(genero)s, %(email)s, %(telefono)s,
            %(ciudad)s, %(pais)s, %(codigo_postal)s, %(fecha_nacimiento)s, %(edad)s,
            %(foto_url)s, %(fecha_registro_api)s, %(segmento_edad)s, %(fecha_procesamiento)s
        )
        ON CONFLICT (uuid) DO UPDATE SET
            nombre              = EXCLUDED.nombre,
            apellido            = EXCLUDED.apellido,
            email               = EXCLUDED.email,
            telefono            = EXCLUDED.telefono,
            segmento_edad       = EXCLUDED.segmento_edad,
            fecha_procesamiento = EXCLUDED.fecha_procesamiento;
    """

    conn = hook.get_conn()
    cursor = conn.cursor()

    insertados = 0
    actualizados = 0

    for record in clean_users:
        cursor.execute(f"SELECT 1 FROM {TARGET_TABLE} WHERE uuid = %(uuid)s", {"uuid": record["uuid"]})
        existe = cursor.fetchone()
        cursor.execute(insert_sql, record)
        if existe:
            actualizados += 1
        else:
            insertados += 1

    conn.commit()
    cursor.close()
    conn.close()

    logging.info(f"✅ Carga completa — Insertados: {insertados} | Actualizados: {actualizados}")

    # Esta es la pieza que antes faltaba y rompía 'notify':
    # ahora 'load' SÍ se ejecuta y SÍ publica este resumen en XCom.
    context["ti"].xcom_push(key="resumen", value={
        "insertados": insertados,
        "actualizados": actualizados,
        "total": len(clean_users),
    })


# ─────────────────────────────────────────────
# TAREA 4 — SAVE LOCAL (respaldo en CSV)
# ─────────────────────────────────────────────
def save_local(**context):
    """
    Guarda los usuarios transformados como CSV local, además de la carga
    en PostgreSQL. Útil para auditar sin necesidad de consultar la BD.
    """
    import os
    import pandas as pd

    clean_users = context["ti"].xcom_pull(key="clean_users", task_ids="transform")
    df = pd.DataFrame(clean_users)

    clean_path = os.path.join(LOCAL_DATA_PATH, "clean")
    os.makedirs(clean_path, exist_ok=True)

    fecha = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    filepath = os.path.join(clean_path, f"usuarios_crm_{fecha}.csv")
    df.to_csv(filepath, index=False, encoding="utf-8")

    latest_path = os.path.join(LOCAL_DATA_PATH, "usuarios_crm_latest.csv")
    df.to_csv(latest_path, index=False, encoding="utf-8")

    logging.info(f"✅ Archivo guardado: {filepath}")
    context["ti"].xcom_push(key="csv_path", value=filepath)


# ─────────────────────────────────────────────
# TAREA 5 — NOTIFY
# ─────────────────────────────────────────────
def notify(**context):
    """
    Imprime un resumen final del pipeline. Maneja de forma segura el caso
    en que 'resumen' no exista, para que nunca vuelva a tronar como antes.
    """
    resumen = context["ti"].xcom_pull(key="resumen", task_ids="load")
    csv_path = context["ti"].xcom_pull(key="csv_path", task_ids="save_local")

    logging.info("=" * 50)
    logging.info("📊 RESUMEN DEL PIPELINE ETL — USUARIOS CRM")
    logging.info("=" * 50)

    if resumen:
        logging.info(f"  Total procesados : {resumen['total']}")
        logging.info(f"  Insertados       : {resumen['insertados']}")
        logging.info(f"  Actualizados     : {resumen['actualizados']}")
    else:
        logging.warning("  ⚠️ No se recibió resumen de la tarea 'load'.")

    logging.info(f"  CSV generado     : {csv_path}")
    logging.info(f"  Fecha ejecución  : {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    logging.info("=" * 50)


# ─────────────────────────────────────────────
# DEFINICIÓN DEL DAG
# ─────────────────────────────────────────────
with DAG(
    dag_id="etl_random_users",
    description="ETL de 1000 usuarios desde RandomUser API hacia PostgreSQL",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["etl", "crm", "usuarios"],
) as dag:

    t_crear_tabla = PythonOperator(task_id="crear_tabla", python_callable=crear_tabla)
    t_extract = PythonOperator(task_id="extract", python_callable=extract)
    t_transform = PythonOperator(task_id="transform", python_callable=transform)
    t_load = PythonOperator(task_id="load", python_callable=load)
    t_save_local = PythonOperator(task_id="save_local", python_callable=save_local)
    t_notify = PythonOperator(task_id="notify", python_callable=notify)

    t_crear_tabla >> t_extract >> t_transform >> t_load >> t_save_local >> t_notify