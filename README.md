# 🚀 ETL Pipeline con Apache Airflow — Dockerizado

> **Proyecto:** Simulacro Data Engineer  
> **Autor:** afguerra26  
> **Repositorio:** [github.com/afguerra26/simulacro-data-engineer](https://github.com/afguerra26/simulacro-data-engineer)

---

## 📋 Tabla de Contenidos

1. [¿Qué hace este proyecto?](#-qué-hace-este-proyecto)
2. [Arquitectura y Stack Tecnológico](#-arquitectura-y-stack-tecnológico)
3. [Estructura del Proyecto](#-estructura-del-proyecto)
4. [Requisitos Previos](#-requisitos-previos)
5. [Cómo correrlo en otra máquina (paso a paso)](#-cómo-correrlo-en-otra-máquina-paso-a-paso)
6. [Detalle del Pipeline ETL](#-detalle-del-pipeline-etl)
7. [Verificación de resultados](#-verificación-de-resultados)
8. [Decisiones técnicas importantes](#-decisiones-técnicas-importantes)
9. [Comandos útiles de referencia](#-comandos-útiles-de-referencia)

---

## 🎯 ¿Qué hace este proyecto?

Este proyecto implementa un pipeline **ETL (Extract, Transform, Load)** completamente automatizado y orquestado con **Apache Airflow**, corriendo en un entorno **100% dockerizado** (sin necesidad de instalar Python, Airflow ni PostgreSQL directamente en la máquina).

### El flujo de datos es el siguiente:

```
[API Externa]          [Airflow]                  [PostgreSQL]
randomuser.me  →→→  Extrae + Limpia  →→→  Tabla usuarios_crm
(1000 usuarios)     con pandas            (postgres-business)
```

**En concreto, el pipeline:**
- Extrae 1000 perfiles de usuarios reales desde la API pública [randomuser.me](https://randomuser.me)
- Transforma y limpia los datos usando `pandas` (normalización de campos, selección de columnas)
- Carga los datos en una base de datos PostgreSQL local
- Guarda un respaldo en CSV
- Notifica el resumen de la ejecución al finalizar

---

## 🛠 Arquitectura y Stack Tecnológico

| Componente | Tecnología | Versión |
|---|---|---|
| Orquestador | Apache Airflow | 2.10.5 |
| Contenedores | Docker + Docker Compose | 29.x / v2 |
| Base de datos (metadata Airflow) | PostgreSQL | 15 |
| Base de datos (negocio) | PostgreSQL | 15 |
| Lenguaje ETL | Python | 3.12 |
| Transformación de datos | pandas | 2.2.x |
| Conexión a Postgres | psycopg2-binary | 2.9.x |
| Executor de Airflow | LocalExecutor | — |

### Diagrama de servicios Docker

```
┌─────────────────────────────────────────────────────┐
│                   Docker Network                     │
│                                                      │
│  ┌─────────────┐      ┌──────────────────────────┐  │
│  │  postgres-  │      │     apache/airflow        │  │
│  │  airflow    │◄─────│  (imagen personalizada    │  │
│  │  (metadata) │      │   con pandas/psycopg2)    │  │
│  └─────────────┘      │                           │  │
│                       │  ┌─────────┐ ┌─────────┐ │  │
│  ┌─────────────┐      │  │Webserver│ │Scheduler│ │  │
│  │  postgres-  │◄─────│  │:8080    │ │         │ │  │
│  │  business   │      │  └─────────┘ └─────────┘ │  │
│  │(datos ETL)  │      └──────────────────────────┘  │
│  └─────────────┘                                     │
└─────────────────────────────────────────────────────┘
```

---

## 📁 Estructura del Proyecto

```
simulacro-data-engineer/
│
├── 📄 Dockerfile              # Imagen personalizada: Airflow + pandas + psycopg2
├── 📄 docker-compose.yml      # Orquesta los 5 servicios Docker
├── 📄 requirements.txt        # Dependencias Python instaladas en la imagen
├── 📄 .env                    # ⚠️ NO versionado — credenciales y configuración local
├── 📄 .gitignore              # Excluye .env, logs/, data/, __pycache__/
│
├── 📁 dags/                   # DAGs de Airflow
│   └── etl_random_users_dag.py   # Pipeline ETL principal
│
├── 📁 plugins/                # Plugins personalizados de Airflow (vacío por ahora)
├── 📁 logs/                   # Logs generados en ejecución (no versionados)
└── 📁 data/                   # Archivos CSV de respaldo (no versionados)
    ├── raw/                   # Datos crudos extraídos de la API
    └── clean/                 # Datos transformados listos para carga
```

---

## ✅ Requisitos Previos

Solo necesitas **una única herramienta** instalada en tu máquina:

### Docker Desktop
- **Windows:** [Descargar Docker Desktop](https://www.docker.com/products/docker-desktop/) — requiere WSL2
- **Mac:** [Descargar Docker Desktop](https://www.docker.com/products/docker-desktop/)
- **Linux (Ubuntu/Debian):**
  ```bash
  sudo apt update && sudo apt install docker.io docker-compose-plugin -y
  sudo usermod -aG docker $USER
  ```

### Verificar que Docker está funcionando
```bash
docker run hello-world
```
Si ves `Hello from Docker!` — estás listo.

> ⚠️ **No necesitas instalar:** Python, Airflow, PostgreSQL, pandas ni ninguna otra dependencia. Todo corre dentro de los contenedores Docker.

---

## 🖥 Cómo correrlo en otra máquina (paso a paso)

### Paso 1 — Clonar el repositorio

```bash
git clone https://github.com/afguerra26/simulacro-data-engineer.git
cd simulacro-data-engineer
```

### Paso 2 — Crear el archivo `.env`

El archivo `.env` **no está en el repositorio** por seguridad (contiene contraseñas). Debes crearlo manualmente en la raíz del proyecto.

Crea un archivo llamado `.env` con este contenido:

```env
# ── Base de datos de metadata de Airflow ──────────────────
POSTGRES_AIRFLOW_USER=airflow
POSTGRES_AIRFLOW_PASSWORD=elige_una_password_segura
POSTGRES_AIRFLOW_DB=airflow_metadata

# ── Base de datos de negocio (donde llegan los datos ETL) ──
BUSINESS_DB_USER=etl_user
BUSINESS_DB_PASSWORD=elige_otra_password_segura
BUSINESS_DB_NAME=usuarios_random

# ── Configuración de Airflow ───────────────────────────────
AIRFLOW_FERNET_KEY=genera_una_nueva_con_el_comando_de_abajo
AIRFLOW_ADMIN_USER=admin
AIRFLOW_ADMIN_PASSWORD=elige_una_password_para_la_ui
AIRFLOW_ADMIN_EMAIL=tu@email.com
```

### Paso 3 — Generar la Fernet Key

La Fernet Key es una clave criptográfica que Airflow usa para cifrar credenciales. Cada instalación debe tener la suya propia. Genérala con Docker (sin necesidad de Python local):

```bash
docker run --rm apache/airflow:2.10.5 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Copia el resultado y pégalo en el `.env` como valor de `AIRFLOW_FERNET_KEY`.

### Paso 4 — Crear las carpetas necesarias

```bash
# En Windows (PowerShell)
mkdir dags, logs, plugins, data\raw, data\clean

# En Mac/Linux
mkdir -p dags logs plugins data/raw data/clean
```

> Si ya clonaste el repo y las carpetas `dags/` y `plugins/` ya existen, omite este paso.

### Paso 5 — Construir las imágenes

```bash
docker compose build
```

Este comando lee el `Dockerfile` e instala `pandas` y `psycopg2` dentro de la imagen de Airflow. Tarda entre 1 y 3 minutos la primera vez.

### Paso 6 — Levantar el stack completo

```bash
docker compose up -d
```

Docker levanta los servicios en este orden automáticamente:
1. `postgres-airflow` y `postgres-business` (bases de datos)
2. `airflow-init` (inicializa la BD y crea el usuario admin) — se detiene solo al terminar
3. `airflow-webserver` y `airflow-scheduler`

### Paso 7 — Verificar que todo está corriendo

```bash
docker compose ps
```

Debes ver algo así:

```
NAME                    STATUS
airflow_scheduler       Up (healthy)
airflow_webserver       Up (healthy)
postgres_airflow_meta   Up (healthy)
postgres_business       Up (healthy)
```

### Paso 8 — Acceder a la interfaz de Airflow

Abre tu navegador en:

```
http://localhost:8080
```

Ingresa con las credenciales que pusiste en tu `.env`:
- **Usuario:** el valor de `AIRFLOW_ADMIN_USER` (por defecto: `admin`)
- **Contraseña:** el valor de `AIRFLOW_ADMIN_PASSWORD`

### Paso 9 — Ejecutar el pipeline ETL

1. En la lista de DAGs busca **`etl_random_users`**
2. Activa el toggle a la izquierda del nombre (cambia de gris a azul)
3. Haz clic en el botón ▶ **Trigger DAG** a la derecha
4. Entra al DAG y observa la vista **Graph** — las tareas se irán poniendo en verde

---

## 🔍 Detalle del Pipeline ETL

**DAG ID:** `etl_random_users`  
**Schedule:** Manual (`None`) — se dispara manualmente o se puede programar  
**Usuarios procesados por ejecución:** 1000

### Flujo de tareas

```
crear_tabla → extract → transform → load → save_local → notify
```

| Tarea | Operador | Qué hace |
|---|---|---|
| `crear_tabla` | `PythonOperator` | Crea la tabla `usuarios_crm` en PostgreSQL si no existe |
| `extract` | `PythonOperator` | Llama a randomuser.me (2 requests × 500 usuarios) y guarda en XCom |
| `transform` | `PythonOperator` | Limpia y normaliza los datos con pandas |
| `load` | `PythonOperator` | Inserta los registros en PostgreSQL vía `PostgresHook` |
| `save_local` | `PythonOperator` | Guarda un CSV de respaldo en `data/clean/` |
| `notify` | `PythonOperator` | Imprime resumen de la ejecución en los logs |

### Esquema de la tabla destino

```sql
CREATE TABLE IF NOT EXISTS usuarios_crm (
    id          SERIAL PRIMARY KEY,
    nombre      VARCHAR(100),
    apellido    VARCHAR(100),
    email       VARCHAR(200),
    telefono    VARCHAR(50),
    pais        VARCHAR(100),
    ciudad      VARCHAR(100),
    fecha_carga TIMESTAMP DEFAULT NOW()
);
```

---

## ✔️ Verificación de resultados

Una vez que el DAG termina con todas las tareas en verde, verifica los datos directamente en PostgreSQL:

```bash
# Contar registros cargados
docker compose exec postgres-business psql -U etl_user -d usuarios_random -c "SELECT COUNT(*) FROM usuarios_crm;"

# Ver una muestra de los datos
docker compose exec postgres-business psql -U etl_user -d usuarios_random -c "SELECT nombre, apellido, email, pais FROM usuarios_crm LIMIT 5;"
```

Resultado esperado:

```
 nombre  | apellido  |             email             |    pais
---------+-----------+-------------------------------+-------------
 Cândido | Fernandes | candido.fernandes@example.com | Brazil
 Philip  | Poulsen   | philip.poulsen@example.com    | Denmark
 Steffen | Gerard    | steffen.gerard@example.com    | Switzerland
...
(1000 rows)
```

---

## 💡 Decisiones técnicas importantes

### ¿Por qué dos bases de datos PostgreSQL?

Airflow necesita su propia base de datos para guardar el estado de los DAGs, logs de ejecución, conexiones, etc. Esta es la BD de **metadata**. La BD de **negocio** (`postgres-business`) es donde llegan los datos del ETL — están completamente separadas para no mezclar infraestructura con datos.

### ¿Por qué un Dockerfile propio y no la imagen oficial directamente?

La imagen oficial `apache/airflow:2.10.5` no incluye `pandas` ni `psycopg2`. Sin el Dockerfile, el DAG fallaría con `ModuleNotFoundError` al intentar importarlos.

### ¿Por qué las credenciales están en `.env` y no en `docker-compose.yml`?

Si las credenciales estuvieran en `docker-compose.yml`, quedarían versionadas en Git y visibles para cualquiera con acceso al repositorio. El `.env` está excluido por `.gitignore`, por lo que nunca sube a GitHub.

### ¿Por qué LocalExecutor y no SequentialExecutor?

El `SequentialExecutor` solo puede correr una tarea a la vez (modo serie). El `LocalExecutor` permite paralelismo dentro de la misma máquina, lo que hace el pipeline más eficiente sin necesidad de infraestructura adicional (como Celery o Kubernetes).

---

## 📚 Comandos útiles de referencia

```bash
# Ver estado de los contenedores
docker compose ps

# Ver logs en tiempo real de un servicio
docker compose logs -f airflow-scheduler
docker compose logs -f airflow-webserver

# Detener todos los contenedores (sin borrar datos)
docker compose stop

# Detener y eliminar contenedores + volúmenes (reset completo)
docker compose down -v

# Reconstruir la imagen después de cambiar Dockerfile o requirements.txt
docker compose build --no-cache

# Verificar que la conexión a Postgres está disponible
docker compose exec airflow-scheduler airflow connections get postgres_destino

# Entrar a la base de datos de negocio directamente
docker compose exec postgres-business psql -U etl_user -d usuarios_random
```

---

## ⚠️ Solución de problemas comunes

| Problema | Causa | Solución |
|---|---|---|
| Contenedor en `unhealthy` | `.env` mal configurado | Revisar variables una por una |
| DAG no aparece en la UI | Archivo no está en `dags/` o tiene error de sintaxis | Revisar logs del scheduler |
| `ModuleNotFoundError: pandas` | No se corrió `docker compose build` | Correr `docker compose build` primero |
| Error de Fernet Key | Se copió la key de otra instalación | Generar una nueva key con el comando del Paso 3 |
| Puerto 8080 ocupado | Otro proceso usa ese puerto | Cambiar el puerto en `docker-compose.yml`: `"8081:8080"` |
| `connection refused` a Postgres | Contenedores aún iniciando | Esperar 30-60 segundos y reintentar |

---

*Proyecto desarrollado como ejercicio práctico de ingeniería de datos — pipeline ETL orquestado con Apache Airflow en entorno Docker local.*