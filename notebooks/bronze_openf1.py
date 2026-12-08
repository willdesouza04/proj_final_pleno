# Databricks notebook source
import requests
import json
import time
from datetime import datetime

# COMMAND ----------

# Define widgets
dbutils.widgets.text("ano", "2025", "Ano")
dbutils.widgets.text("tipo_sessao", "Race", "Tipo de Sessão")
dbutils.widgets.text("extrair", "nao", "Extrair dados? (sim/nao)")

# COMMAND ----------

# Get widget values
ano = dbutils.widgets.get("ano")
tipo_sessao = dbutils.widgets.get("tipo_sessao")
extrair = dbutils.widgets.get("extrair")

print(f"Parâmetros: ano={ano}, tipo_sessao={tipo_sessao}, extrair={extrair}")

# COMMAND ----------

# Constants
BASE_URL = "https://api.openf1.org"
LANDING_PATH = "/Volumes/f1/bronze/landing/openf1"
REQUEST_PAUSE = 2.1  # seconds between requests (30 req/min = 2 sec/req, usando 2.1 para margem)
MAX_RETRIES = 3

# COMMAND ----------

def retry_with_backoff(url, max_retries=MAX_RETRIES):
    """Make request with retry logic: 429/5xx retry with backoff, 400 no retry"""
    for attempt in range(max_retries):
        try:
            response = requests.get(url, timeout=10)

            if response.status_code == 400:
                print(f"  [400] Bad Request - não retentando")
                return None
            elif response.status_code in [429, 500, 502, 503, 504]:
                wait_time = 2 ** attempt
                print(f"  [{response.status_code}] Tentativa {attempt + 1}/{max_retries}, aguardando {wait_time}s...")
                time.sleep(wait_time)
                continue
            else:
                response.raise_for_status()
                return response
        except Exception as e:
            if attempt < max_retries - 1:
                wait_time = 2 ** attempt
                print(f"  Erro na tentativa {attempt + 1}: {e}. Aguardando {wait_time}s...")
                time.sleep(wait_time)
            else:
                print(f"  Erro após {max_retries} tentativas: {e}")
                return None
    return None

# COMMAND ----------

def save_json_response(endpoint, ano, session_key, data):
    """Save raw JSON response, skip if file already exists"""
    if session_key:
        dir_path = f"{LANDING_PATH}/{endpoint}/ano={ano}/session_key={session_key}"
    else:
        dir_path = f"{LANDING_PATH}/{endpoint}/ano={ano}"

    file_path = f"{dir_path}/data.json"

    try:
        dbutils.fs.ls(file_path)
        print(f"  ✓ Arquivo já existe: {file_path}")
        return False
    except:
        pass

    dbutils.fs.mkdirs(dir_path)
    json_content = json.dumps(data)
    dbutils.fs.put(file_path, json_content, overwrite=False)
    print(f"  ✓ Gravado: {file_path}")
    return True

# COMMAND ----------

if extrair == "sim":
    print(f"\n=== Iniciando extração de dados ===")
    print(f"Ano: {ano}, Tipo de Sessão: {tipo_sessao}\n")

    # Step 1: Get sessions
    sessions_url = f"{BASE_URL}/v1/sessions?year={ano}&session_name={tipo_sessao}"
    print(f"1. Chamando /v1/sessions...")

    response = retry_with_backoff(sessions_url)
    time.sleep(REQUEST_PAUSE)

    if not response or response.status_code != 200:
        raise Exception("Erro ao obter sessões")

    sessions = response.json()
    num_sessions = len(sessions)
    print(f"   Encontradas {num_sessions} sessões\n")

    # Save sessions response
    save_json_response("sessions", ano, None, sessions)
    time.sleep(REQUEST_PAUSE)

    # Step 2-4: For each session, get drivers, stints, laps
    endpoints = ["drivers", "stints", "laps"]

    for idx, session in enumerate(sessions, 1):
        session_key = session.get("session_key")
        if not session_key:
            print(f"⚠ Sessão {idx} sem session_key, pulando")
            continue

        print(f"\n2-4. Processando sessão {idx}/{num_sessions} (session_key={session_key})")

        for endpoint in endpoints:
            endpoint_url = f"{BASE_URL}/v1/{endpoint}?session_key={session_key}"
            print(f"   Chamando /v1/{endpoint}...")

            response = retry_with_backoff(endpoint_url)
            time.sleep(REQUEST_PAUSE)

            if response and response.status_code == 200:
                data = response.json()
                save_json_response(endpoint, ano, session_key, data)
            else:
                print(f"   ✗ Erro ao obter {endpoint}")

    print(f"\n=== Extração concluída ===\n")

# COMMAND ----------

# Step 5: Read landing and create bronze tables
from pyspark.sql.functions import col

print("5. Lendo dados do landing e criando tabelas bronze...\n")

endpoints = ["sessions", "drivers", "stints", "laps"]

for endpoint in endpoints:
    endpoint_path = f"{LANDING_PATH}/{endpoint}"
    table_name = f"f1.bronze.{endpoint}_raw"

    df = (spark.read
            .option("multiLine", "true")
            .option("recursiveFileLookup", "true")
            .json(endpoint_path)
            .withColumn("_arquivo", col("_metadata.file_path"))
            .withColumn("_ingerido_em", col("_metadata.file_modification_time")))

    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table_name)
    print(f"   ✓ {table_name}: {df.count()} linhas")
# COMMAND ----------

# Step 6: Print summary
print("\n6. Resumo final:\n")

for endpoint in endpoints:
    table_name = f"f1.bronze.{endpoint}_raw"
    try:
        count = spark.sql(f"SELECT COUNT(*) as count FROM {table_name}").collect()[0][0]
        print(f"   {table_name}: {count} linhas")
    except:
        print(f"   {table_name}: não existe ou erro ao contar")
