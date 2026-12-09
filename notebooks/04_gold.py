# Databricks notebook source

# COMMAND ----------

# Gold layer: agregações por composto, piloto e equipe
print("=== Transformando camada GOLD ===\n")

# COMMAND ----------

# 1. gold.voltas_por_composto_piloto
print("1. Criando f1.gold.voltas_por_composto_piloto...\n")

spark.sql("""
CREATE OR REPLACE TABLE f1.gold.voltas_por_composto_piloto (
  session_key BIGINT COMMENT 'Session identifier from OpenF1',
  ano BIGINT COMMENT 'Year of the race',
  corrida STRING COMMENT 'Country name (race location)',
  driver_number BIGINT COMMENT 'Driver number',
  piloto STRING COMMENT 'Driver name acronym',
  composto STRING COMMENT 'Tyre compound: HARD, INTERMEDIATE, MEDIUM, SOFT',
  voltas BIGINT COMMENT 'Number of laps on this compound',
  stints BIGINT COMMENT 'Number of distinct stints for this compound'
)
USING DELTA
TBLPROPERTIES (
  'comment' = 'Gold layer: lap count by tyre compound, driver, and race'
)
""")

spark.sql("""
INSERT INTO f1.gold.voltas_por_composto_piloto
SELECT
  v.session_key,
  s.year as ano,
  s.country_name as corrida,
  v.driver_number,
  d.name_acronym as piloto,
  v.compound as composto,
  COUNT(*) as voltas,
  COUNT(DISTINCT v.stint_number) as stints
FROM f1.silver.voltas v
INNER JOIN f1.bronze.sessions_raw s ON v.session_key = s.session_key
INNER JOIN f1.bronze.drivers_raw d
  ON v.session_key = d.session_key
  AND v.driver_number = d.driver_number
WHERE v.dq_flag IS NULL AND v.compound IS NOT NULL
GROUP BY v.session_key, s.year, s.country_name, v.driver_number, d.name_acronym, v.compound
ORDER BY ano DESC, session_key, driver_number, composto
""")

row_count = spark.sql("SELECT COUNT(*) as count FROM f1.gold.voltas_por_composto_piloto").collect()[0][0]
print(f"   ✓ f1.gold.voltas_por_composto_piloto: {row_count} linhas\n")

# COMMAND ----------

# 2. gold.voltas_por_composto_equipe
print("2. Criando f1.gold.voltas_por_composto_equipe...\n")

spark.sql("""
CREATE OR REPLACE TABLE f1.gold.voltas_por_composto_equipe (
  ano BIGINT COMMENT 'Year of the race',
  equipe STRING COMMENT 'Team name',
  composto STRING COMMENT 'Tyre compound: HARD, INTERMEDIATE, MEDIUM, SOFT',
  voltas BIGINT COMMENT 'Total laps by team on this compound'
)
USING DELTA
TBLPROPERTIES (
  'comment' = 'Gold layer: lap count by tyre compound and team'
)
""")

spark.sql("""
INSERT INTO f1.gold.voltas_por_composto_equipe
SELECT
  s.year as ano,
  d.team_name as equipe,
  v.compound as composto,
  COUNT(*) as voltas
FROM f1.silver.voltas v
INNER JOIN f1.bronze.sessions_raw s ON v.session_key = s.session_key
INNER JOIN f1.bronze.drivers_raw d
  ON v.session_key = d.session_key
  AND v.driver_number = d.driver_number
WHERE v.dq_flag IS NULL AND v.compound IS NOT NULL
GROUP BY s.year, d.team_name, v.compound
ORDER BY ano DESC, equipe, composto
""")

row_count = spark.sql("SELECT COUNT(*) as count FROM f1.gold.voltas_por_composto_equipe").collect()[0][0]
print(f"   ✓ f1.gold.voltas_por_composto_equipe: {row_count} linhas\n")

# COMMAND ----------

# 3. Conferência final
print("3. Conferência final:\n")

voltas_valid = spark.sql("""
SELECT COUNT(*) as count FROM f1.silver.voltas
WHERE dq_flag IS NULL AND compound IS NOT NULL
""").collect()[0][0]

voltas_piloto = spark.sql("""
SELECT COALESCE(SUM(voltas), 0) as count FROM f1.gold.voltas_por_composto_piloto
""").collect()[0][0]

voltas_equipe = spark.sql("""
SELECT COALESCE(SUM(voltas), 0) as count FROM f1.gold.voltas_por_composto_equipe
""").collect()[0][0]

print(f"   silver.voltas (válidas com compound): {voltas_valid} linhas")
print(f"   gold.voltas_por_composto_piloto (soma): {voltas_piloto} linhas")
print(f"   gold.voltas_por_composto_equipe (soma): {voltas_equipe} linhas")

if voltas_valid == voltas_piloto == voltas_equipe:
    print(f"   ✓ Contagens coincidem\n")
else:
    print(f"   ⚠ Diferenças detectadas\n")

# COMMAND ----------

# 4. Amostra de dados
print("4. Amostra de f1.gold.voltas_por_composto_piloto:\n")
spark.sql("SELECT * FROM f1.gold.voltas_por_composto_piloto LIMIT 5").display()

# COMMAND ----------

print("5. Amostra de f1.gold.voltas_por_composto_equipe:\n")
spark.sql("SELECT * FROM f1.gold.voltas_por_composto_equipe LIMIT 5").display()

# COMMAND ----------

print("=== Camada GOLD concluída com sucesso ===")
