import sqlite3
import json
import time
import sys
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS, ASYNCHRONOUS
from influxdb_client.client.exceptions import InfluxDBError

# ================== CONFIGURACIÓN ==================
# Rutas de los archivos SQLite
DB_FILES = [
    "/data/vlf/PIU/data/amplitude_ANTAR.db",
    "/data/vlf/PLO/data/amplitude_PLO.db",
    "/data/vlf/AQP/data/amplitude_SBY.db"
]
STATIONS_LABEL = ["PIU", "PLO", "SBY"]
# Nombre de la tabla dentro de cada SQLite
TABLE_NAME = "localbackup"  # cámbialo según tu caso

# Configuración de InfluxDB
INFLUX_URL = "http://192.168.50.122:8086"   # URL de tu instancia
INFLUX_TOKEN = "Qplyh9OAZc_mHiJ79V3QP91GErma4012r6qAkArf1RppHWoXgL19EYmInIz_5lfZn_cZi6MIixFP36NrKkNnog=="              # Token de acceso
INFLUX_ORG = "vlf"         # Organización
INFLUX_BUCKET = "VLF-PERU"  # Bucket destino (debe existir o se crea)

# Medición (measurement) en InfluxDB
MEASUREMENT = "AMP-"  # ej. "datos_estacion"

# ================== FUNCIONES AUXILIARES ==================

def create_bucket_if_not_exists(client, bucket_name, org):
    """Crea el bucket si no existe (requiere permisos)."""
    buckets_api = client.buckets_api()
    buckets = buckets_api.find_buckets().buckets
    if not any(b.name == bucket_name for b in buckets):
        print(f"Bucket '{bucket_name}' no existe, creándolo...")
        buckets_api.create_bucket(bucket_name=bucket_name, org=org)
        print("Bucket creado.")
    else:
        print(f"Bucket '{bucket_name}' ya existe.")

def send_data_to_influx(write_api, bucket, org, measurement, timestamp, amplitudes):
    """Envía un punto a InfluxDB."""
    point = Point(measurement).time(timestamp, WritePrecision.NS)
    for field_name, value in amplitudes.items():
        # Asegurarse de que el valor sea numérico (int o float)
        if isinstance(value, (int, float)):
            point.field(field_name, value)
        else:
            print(f"  Advertencia: campo '{field_name}' no numérico, ignorado.")
    write_api.write(bucket=bucket, org=org, record=point)

def process_db_file(db_path, table_name, write_api, bucket, org, measurement):
    """
    Lee todos los registros de un archivo SQLite y los envía a InfluxDB.
    Retorna el número de registros enviados.
    """
    print(f"\nProcesando archivo: {db_path}")
    sent_count = 0
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()

    # Consulta todos los registros (sin filtrar por 'sent')
    cursor.execute(f"SELECT id, timestamp, data FROM {table_name}")
    rows = cursor.fetchall()
    total = len(rows)
    print(f"  Registros encontrados: {total}")

    for idx, row in enumerate(rows, start=1):
        pid, ts_sqlite, data_json = row
        try:
            data = json.loads(data_json)
            # Ajusta según tu JSON: puede que 'timestamp' esté en data o uses 'ts_sqlite'
            timestamp = data.get("timestamp", ts_sqlite)
            amplitudes = data["amplitudes"]

            # Enviar a InfluxDB
            send_data_to_influx(write_api, bucket, org, measurement, timestamp, amplitudes)
            sent_count += 1
            if idx % 100 == 0:
                print(f"  Progreso: {idx}/{total} enviados")
        except json.JSONDecodeError as e:
            print(f"  Error JSON en id={pid}: {e}")
        except KeyError as e:
            print(f"  Falta clave {e} en id={pid}")
        except Exception as e:
            print(f"  Error inesperado en id={pid}: {e}")
            # Opcional: reintentar si es error de conexión
            # (ver bloque de reintentos más abajo)
            continue

    conn.close()
    print(f"  Total enviados desde este archivo: {sent_count}")
    return sent_count

# ================== BLOQUE PRINCIPAL ==================
def main():
    # 1. Conectar a InfluxDB
    print("Conectando a InfluxDB...")
    client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)

    # Verificar conexión y bucket
    try:
        health = client.health()
        if health.status != "pass":
            print("InfluxDB no está saludable, abortando.")
            sys.exit(1)
    except Exception as e:
        print(f"No se pudo conectar a InfluxDB: {e}")
        sys.exit(1)

    create_bucket_if_not_exists(client, INFLUX_BUCKET, INFLUX_ORG)

    # Usar API de escritura síncrona (puedes cambiarlo a ASYNCHRONOUS para mayor rendimiento)
    write_api = client.write_api(write_options=SYNCHRONOUS)

    # 2. Procesar cada archivo
    total_sent = 0
    for k, db_file in enumerate(DB_FILES):
        try:
            sent = process_db_file(db_file, TABLE_NAME, write_api,
                                   INFLUX_BUCKET, INFLUX_ORG, f"{MEASUREMENT}{STATIONS_LABEL[k]}")
            total_sent += sent
        except sqlite3.Error as e:
            print(f"Error SQLite en {db_file}: {e}")
        except Exception as e:
            print(f"Error general en {db_file}: {e}")

    print(f"\nCarga completada. Total de registros enviados: {total_sent}")
    client.close()

if __name__ == "__main__":
    # Bucle de reintentos general (si la conexión a InfluxDB falla durante la ejecución)
    while True:
        try:
            main()
            break  # Salir si todo fue exitoso
        except (InfluxDBError, ConnectionError, TimeoutError) as e:
            print(f"Error de conexión: {e}. Reintentando en 10 segundos...")
            time.sleep(10)
        except Exception as e:
            print(f"Error fatal: {e}")
            sys.exit(1)