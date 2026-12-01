# Databricks notebook source
# MAGIC %sql
# MAGIC -- 1. Crear tu esquema propio (igual que genai_course en la imagen)
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.finanzas_agent;
# MAGIC
# MAGIC -- 2. Crear tu volumen para subir los PDFs de libros y CSVs
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.finanzas_agent.dataset;
# MAGIC
# MAGIC -- 3. Seleccionarlo por defecto para que todo lo que guardes caiga ahí
# MAGIC USE CATALOG workspace;
# MAGIC USE SCHEMA finanzas_agent;

# COMMAND ----------

import numpy as np
import pandas as pd

# Asegurar que trabajamos en tu esquema
spark.sql("USE CATALOG workspace")
spark.sql("USE SCHEMA finanzas_agent")

np.random.seed(42)

# 1. CAPA BRONCE: Simulación de 6 meses para 6 perfiles
perfiles = [
    {"id": "U01", "perfil": "Estudiante", "salario": 900000, "vivienda": 200000, "comida": 250000, "transporte": 120000, "hormiga": 240000, "deudas": 40000},
    {"id": "U02", "perfil": "Primer empleo impulsivo", "salario": 1800000, "vivienda": 600000, "comida": 400000, "transporte": 180000, "hormiga": 420000, "deudas": 150000},
    {"id": "U03", "perfil": "Profesional disciplinado", "salario": 2800000, "vivienda": 900000, "comida": 500000, "transporte": 200000, "hormiga": 300000, "deudas": 100000},
    {"id": "U04", "perfil": "Independiente variable", "salario": 3500000, "vivienda": 1000000, "comida": 600000, "transporte": 250000, "hormiga": 550000, "deudas": 400000},
    {"id": "U05", "perfil": "Hogar con deuda", "salario": 4200000, "vivienda": 1400000, "comida": 1100000, "transporte": 350000, "hormiga": 300000, "deudas": 850000},
    {"id": "U06", "perfil": "Alto ingreso sin control", "salario": 7500000, "vivienda": 2250000, "comida": 1000000, "transporte": 600000, "hormiga": 1500000, "deudas": 1150000},
]

meses = ["2026-01", "2026-02", "2026-03", "2026-04", "2026-05", "2026-06"]
filas = []

for p in perfiles:
    for m in meses:
        factor_sal = np.random.uniform(0.85, 1.15) if p["id"] == "U04" else 1.0
        sal = round(p["salario"] * factor_sal, -3)
        viv = round(p["vivienda"] * np.random.uniform(0.98, 1.02), -3)
        com = round(p["comida"] * np.random.uniform(0.92, 1.08), -3)
        tra = round(p["transporte"] * np.random.uniform(0.90, 1.10), -3)
        hor = round(p["hormiga"] * np.random.uniform(0.80, 1.25), -3)
        deu = round(p["deudas"], -3)

        gasto_total = viv + com + tra + hor + deu
        ahorro = sal - gasto_total

        filas.append({
            "usuario_id": p["id"],
            "perfil": p["perfil"],
            "mes": m,
            "salario_mensual": float(sal),
            "vivienda": float(viv),
            "alimentacion": float(com),
            "transporte": float(tra),
            "ocio_y_hormiga": float(hor),
            "deudas_otros": float(deu),
            "gasto_total": float(gasto_total),
            "ahorro_mensual": float(ahorro)
        })

df_bronce = pd.DataFrame(filas)
spark.createDataFrame(df_bronce).write.mode("overwrite").saveAsTable("bronze_gastos_usuarios")

# 2. CAPA PLATA: Limpieza y métricas porcentuales
df_plata = df_bronce.copy()
df_plata["pct_ahorro"] = ((df_plata["ahorro_mensual"] / df_plata["salario_mensual"]) * 100).round(1)
df_plata["pct_hormiga"] = ((df_plata["ocio_y_hormiga"] / df_plata["salario_mensual"]) * 100).round(1)
df_plata["pct_deudas"] = ((df_plata["deudas_otros"] / df_plata["salario_mensual"]) * 100).round(1)

spark.createDataFrame(df_plata).write.mode("overwrite").saveAsTable("silver_gastos_metricas")

# 3. CAPA ORO: Consolidado de 6 meses y diagnóstico base
df_oro = (
    df_plata.groupby(["usuario_id", "perfil"], as_index=False)
    .agg(
        meses_registrados=("mes", "count"),
        salario_promedio=("salario_mensual", "mean"),
        ingreso_total_6m=("salario_mensual", "sum"),
        gasto_total_6m=("gasto_total", "sum"),
        ahorro_total_6m=("ahorro_mensual", "sum"),
        hormiga_total_6m=("ocio_y_hormiga", "sum"),
        deudas_total_6m=("deudas_otros", "sum"),
    )
)

df_oro["salario_promedio"] = df_oro["salario_promedio"].round(0)
df_oro["pct_ahorro_6m"] = ((df_oro["ahorro_total_6m"] / df_oro["ingreso_total_6m"]) * 100).round(1)

def clasificar_perfil(row):
    if row["pct_ahorro_6m"] >= 20 and row["deudas_total_6m"] <= row["ingreso_total_6m"] * 0.10:
        return "Apto para evaluar inversión con excedente"
    if row["deudas_total_6m"] > row["ingreso_total_6m"] * 0.15:
        return "Priorizar control de deudas y flujo"
    return "Optimizar gastos variables / hormiga"

df_oro["diagnostico_base"] = df_oro.apply(clasificar_perfil, axis=1)
spark.createDataFrame(df_oro).write.mode("overwrite").saveAsTable("gold_perfiles_consolidados")

display(spark.read.table("gold_perfiles_consolidados"))

# COMMAND ----------

spark.sql("USE CATALOG workspace")
spark.sql("USE SCHEMA finanzas_agent")

# Leemos todos los archivos subidos al volumen dataset
ruta_volumen = "/Volumes/workspace/finanzas_agent/dataset/"

bronze_docs_df = (
    spark.read.format("binaryFile")
    .load(ruta_volumen)
    .select("path", "modificationTime", "length", "content")
)

bronze_docs_df.write.mode("overwrite").saveAsTable("bronze_docs_raw")
display(spark.read.table("bronze_docs_raw").select("path", "length"))

# COMMAND ----------

from pyspark.sql.functions import expr

endpoint = "databricks-gpt-oss-20b"

prompt_prefix = '''
You are a helpful assistant. Given a JSON object representing a parsed document (with pages, elements, and metadata), convert the content into clean, readable markdown. Use "== page ==" to separate each page without adding page number. Preserve important structure such as pages, headers, tables, and captions. Do not include any JSON or code blocks in the output—just the clean markdown text.

JSON:

'''

bronze_df = spark.read.table("bronze_docs_raw")

parsed_df = (
    bronze_df.withColumn(
        "parsed_content",
        expr("""ai_parse_document(content, map("version", "2.0"))""")
    )
    .withColumn(
        "plain_text",
        expr(f"""ai_query('{endpoint}',
                          CONCAT('{prompt_prefix}', CAST(parsed_content AS STRING)),
                          responseFormat => '{{"type":"text"}}'
                        )""")
    )
    .select("path", "parsed_content", "plain_text")
)

parsed_df.write.mode("overwrite").saveAsTable("silver_docs_parsed")
display(spark.read.table("silver_docs_parsed").select("path", "plain_text"))

# COMMAND ----------

from pyspark.sql.functions import col, explode, split, trim, monotonically_increasing_id

spark.sql("USE CATALOG workspace")
spark.sql("USE SCHEMA finanzas_agent")

silver_docs = spark.read.table("silver_docs_parsed")

# Dividimos cada documento usando el separador "== page ==" que creamos antes
gold_chunks = (
    silver_docs
    .withColumn("chunk_text", explode(split(col("plain_text"), "== page ==")))
    .withColumn("chunk_text", trim(col("chunk_text")))
    .filter(col("chunk_text") != "")
    .withColumn("chunk_id", monotonically_increasing_id())
    .select("chunk_id", "path", "chunk_text")
)

gold_chunks.write.mode("overwrite").saveAsTable("gold_docs_chunked")
display(spark.read.table("gold_docs_chunked").limit(10))


# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.finanzas_agent.gastos_manuales_usuario (
# MAGIC     id_gasto BIGINT GENERATED ALWAYS AS IDENTITY,
# MAGIC     usuario_id STRING,
# MAGIC     fecha DATE,
# MAGIC     categoria STRING,
# MAGIC     descripcion STRING,
# MAGIC     monto DOUBLE
# MAGIC );