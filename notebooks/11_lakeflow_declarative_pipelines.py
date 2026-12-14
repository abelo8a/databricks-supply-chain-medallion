# Módulo 11: Lakeflow Declarative Pipelines (DLT) con Reglas de Calidad
# Define un pipeline ETL declarativo de extremo a extremo (Bronze → Silver → Gold) gestionado automáticamente por Databricks, incorporando validación de calidad de datos en tiempo real (Expectations) y vistas materializadas

from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col, trim, initcap, lower, when, lit, to_date,
    round as spark_round, current_timestamp, count, sum as spark_sum
)
from pyspark.sql.types import IntegerType, DecimalType

# Bloque 1 (bronze_dlt_supply_chain): Definición de @dp.table para ingesta incremental continua desde el Volumen mediante cloudFiles

# 1. CAPA BRONZE: Streaming Table leyendo con Auto Loader (cloudFiles)
@dp.table(
    name="bronze_dlt_supply_chain",
    comment="Ingesta incremental automática desde el Volumen de Unity Catalog"
)
def bronze_dlt_supply_chain():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .load("/Volumes/workspace/supply_bronze/raw_files/")
        .withColumn("archivo_origen", col("_metadata.file_path"))
        .withColumn("fecha_ingesta_dlt", current_timestamp())
    )

# Bloque 2 (silver_dlt_envios_validados): Limpieza, cálculo de PPV y aplicación de reglas de calidad (@dp.expect_or_drop y @dp.expect) antes de admitir registros en Silver.

# 2. CAPA SILVER: Streaming Table con Reglas de Calidad (Expectations)
@dp.table(
    name="silver_dlt_envios_validados",
    comment="Tabla Silver limpia con expectativas de calidad y cálculo de PPV"
)
@dp.expect_or_drop("id_envio_valido", "id_envio IS NOT NULL")
@dp.expect_or_drop("cantidad_positiva", "cantidad > 0")
@dp.expect("pais_conocido", "LOWER(TRIM(pais)) <> 'pais_invalido'")
def silver_dlt_envios_validados():
    return (
        spark.readStream.table("bronze_dlt_supply_chain")
        .select(
            trim(col("ID_Envio")).alias("id_envio"),
            to_date(col("Fecha_Orden"), "yyyy-MM-dd").alias("fecha_orden"),
            trim(col("Producto")).alias("producto"),
            initcap(trim(col("Categoria"))).alias("categoria"),
            col("Cantidad").cast(IntegerType()).alias("cantidad"),
            col("Costo_Unitario_Estandar").cast(DecimalType(12, 2)).alias("costo_unitario_estandar"),
            col("Costo_Unitario_Real").cast(DecimalType(12, 2)).alias("costo_unitario_real"),
            spark_round(
                (col("Costo_Unitario_Real").cast(DecimalType(12, 2)) - col("Costo_Unitario_Estandar").cast(DecimalType(12, 2))) * col("Cantidad").cast(IntegerType()),
                2
            ).alias("ppv_monto"),
            initcap(trim(col("Metodo_Transporte"))).alias("metodo_transporte"),
            initcap(trim(col("Estado_Envio"))).alias("estado_envio"),
            trim(col("Region")).alias("region"),
            trim(col("Proveedor")).alias("proveedor"),
            when(
                (lower(trim(col("Pais"))) == "pais_invalido") & (lower(trim(col("Ciudad"))) == "hamburg"),
                lit("Germany")
            ).when(
                lower(trim(col("Pais"))) == "pais_invalido",
                lit("Desconocido")
            ).otherwise(initcap(trim(col("Pais")))).alias("pais"),
            col("fecha_ingesta_dlt")
        )
    )

# Bloque 3 (gold_dlt_resumen_regional): Definición de @dp.materialized_view ejecutiva con el resumen de envíos y variación PPV por región y país.

# 3. CAPA GOLD: Materialized View con agregaciones ejecutivas automáticas
@dp.materialized_view(
    name="gold_dlt_resumen_regional",
    comment="Vista materializada ejecutiva actualizada automáticamente por Lakeflow"
)
def gold_dlt_resumen_regional():
    return (
        spark.read.table("silver_dlt_envios_validados")
        .groupBy("region", "pais")
        .agg(
            count("id_envio").alias("total_envios"),
            spark_sum("cantidad").alias("unidades_totales"),
            spark_round(spark_sum("ppv_monto"), 2).alias("variacion_ppv_neta_usd")
        )
    )
