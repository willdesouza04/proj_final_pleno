# Databricks notebook source

# COMMAND ----------

# Silver layer: Voltas (Laps with Stints - grain: one row per lap per driver per race)
print("=== Transformando camada SILVER: Voltas ===\n")

# COMMAND ----------

# Step 1: Confirm valid compound values from observed data
print("1. Validando valores de compound...\n")

valid_compounds_df = spark.sql("""
SELECT DISTINCT compound
FROM f1.bronze.stints_raw
WHERE compound IS NOT NULL
ORDER BY compound
""")

valid_compounds = [row[0] for row in valid_compounds_df.collect()]

print(f"   Valores válidos de compound: {valid_compounds}\n")

# COMMAND ----------

# Step 2: Check for duplicates in laps_raw
print("2. Verificando duplicatas em laps_raw...\n")

duplicates_count = spark.sql("""
SELECT COUNT(*) as count
FROM (
  SELECT session_key, driver_number, lap_number, COUNT(*) as cnt
  FROM f1.bronze.laps_raw
  GROUP BY session_key, driver_number, lap_number
  HAVING cnt > 1
)
""").collect()[0][0]

if duplicates_count > 0:
    print(f"   ⚠ Encontradas {duplicates_count} duplicatas. Documentando em docs/decisoes.md\n")
else:
    print(f"   ✓ Nenhuma duplicata encontrada\n")

# COMMAND ----------

# Step 3: Join laps_raw with stints_raw, applying overlap resolution rule
print("3. Juntando laps_raw com stints_raw (resolvendo overlaps)...\n")

spark.sql("""
CREATE OR REPLACE TEMP VIEW voltas_staging AS
SELECT
  l.session_key,
  l.driver_number,
  l.lap_number,
  l.lap_duration,
  l.is_pit_out_lap,
  l.i1_speed,
  l.i2_speed,
  l.st_speed,
  l.date_start,
  s.compound,
  s.stint_number,
  s.lap_start,
  s.lap_end,
  s.tyre_age_at_start,
  l._ingerido_em,
  l._arquivo
FROM f1.bronze.laps_raw l
LEFT JOIN f1.bronze.stints_raw s
  ON l.session_key = s.session_key
  AND l.driver_number = s.driver_number
  AND l.lap_number >= s.lap_start
  AND l.lap_number <= s.lap_end
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY l.session_key, l.driver_number, l.lap_number
  ORDER BY s.stint_number ASC
) = 1
""")

# COMMAND ----------

# Step 4: Apply data quality rules
print("4. Aplicando regras de qualidade de dados...\n")

valid_compounds_str = "'" + "','".join(valid_compounds) + "'"

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW voltas_dq AS
SELECT
  *,
  CASE
    WHEN compound IS NULL THEN 'volta_sem_stint'
    WHEN lap_number < 1 THEN 'lap_number_invalido'
    WHEN compound NOT IN ({valid_compounds_str}) THEN 'compound_invalido'
    ELSE NULL
  END as dq_flag
FROM voltas_staging
""")

# Count violations for each rule
print("   Contagem de violações:\n")

violations = {
    'volta_sem_stint': spark.sql("SELECT COUNT(*) FROM voltas_dq WHERE dq_flag = 'volta_sem_stint'").collect()[0][0],
    'lap_number_invalido': spark.sql("SELECT COUNT(*) FROM voltas_dq WHERE dq_flag = 'lap_number_invalido'").collect()[0][0],
    'compound_invalido': spark.sql("SELECT COUNT(*) FROM voltas_dq WHERE dq_flag = 'compound_invalido'").collect()[0][0],
}

for rule, count in violations.items():
    print(f"     (!) {rule}: {count}")

print()

# COMMAND ----------

# Step 5: Create silver.voltas table with explicit CREATE TABLE, COMMENTS, PRIMARY KEY, and CDF
print("5. Criando tabela f1.silver.voltas...\n")

spark.sql("""
CREATE TABLE IF NOT EXISTS f1.silver.voltas (
  session_key BIGINT COMMENT 'Session identifier from OpenF1',
  driver_number BIGINT COMMENT 'Driver number in the session',
  lap_number BIGINT COMMENT 'Lap number',
  lap_duration DOUBLE COMMENT 'Duration of this lap in seconds',
  is_pit_out_lap BOOLEAN COMMENT 'Whether this was a pit out lap',
  i1_speed BIGINT COMMENT 'Speed at sector 1 measurement point',
  i2_speed BIGINT COMMENT 'Speed at sector 2 measurement point',
  st_speed BIGINT COMMENT 'Speed at DRS/Speed trap measurement point',
  date_start STRING COMMENT 'Lap start timestamp',
  compound STRING COMMENT 'Tyre compound: soft, medium, hard',
  stint_number BIGINT COMMENT 'Stint number for this tire compound',
  lap_start BIGINT COMMENT 'First lap of this stint',
  lap_end BIGINT COMMENT 'Last lap of this stint',
  tyre_age_at_start BIGINT COMMENT 'Age of tyre at start of stint',
  dq_flag STRING COMMENT 'Data quality flag: null if valid, violation code if invalid',
  _ingerido_em TIMESTAMP COMMENT 'Ingestion timestamp',
  _arquivo STRING COMMENT 'Source file path',
  CONSTRAINT voltas_pk PRIMARY KEY (session_key, driver_number, lap_number)
)
USING DELTA
TBLPROPERTIES (
  'delta.enableChangeDataFeed' = 'true',
  'comment' = 'Silver layer: laps with compound and stint info, grain=one row per lap per driver per race'
)
""")

print("   ✓ Tabela f1.silver.voltas criada\n")

# COMMAND ----------

# Step 6: Merge load (idempotent)
print("6. Carregando via MERGE (idempotente)...\n")

spark.sql("""
MERGE INTO f1.silver.voltas target
USING voltas_dq source
ON target.session_key = source.session_key
  AND target.driver_number = source.driver_number
  AND target.lap_number = source.lap_number
WHEN MATCHED AND source._ingerido_em > target._ingerido_em THEN
  UPDATE SET *
WHEN NOT MATCHED THEN
  INSERT *
""")

print("   ✓ MERGE concluído\n")

# COMMAND ----------

# Step 7: Verification
print("7. Conferência de contagens...\n")

laps_raw_count = spark.sql("SELECT COUNT(*) FROM f1.bronze.laps_raw").collect()[0][0]
voltas_silver_count = spark.sql("SELECT COUNT(*) FROM f1.silver.voltas").collect()[0][0]

print(f"   laps_raw: {laps_raw_count} linhas")
print(f"   silver.voltas: {voltas_silver_count} linhas")

if laps_raw_count == voltas_silver_count:
    print(f"   ✓ Contagens coincidem\n")
else:
    print(f"   ⚠ Diferença de {abs(laps_raw_count - voltas_silver_count)} linhas\n")

# COMMAND ----------

# Show sample data
print("8. Amostra de dados:\n")
spark.sql("SELECT * FROM f1.silver.voltas LIMIT 10").display()

# COMMAND ----------

print("=== Camada SILVER: Voltas concluída com sucesso ===")
