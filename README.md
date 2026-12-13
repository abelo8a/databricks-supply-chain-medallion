# 🚚 Databricks Supply Chain Lakehouse (Medallion Architecture)

End-to-end **Data Engineering & Analytics** project built on **Databricks** and **Delta Lake**, implementing a multi-layered **Medallion Architecture** (`Bronze → Silver → Gold`) governed by **Unity Catalog**. The pipeline ingests multi-day logistics data, enforces automated data quality rules, tracks historical supplier pricing via **SCD Type 2**, and computes core supply chain KPIs (**PPV** and **OTIF**).

Proyecto integral de **Ingeniería de Datos y Analítica** construido en **Databricks** y **Delta Lake**, implementando una **Arquitectura Medallion** (`Bronze → Silver → Gold`) gobernada mediante **Unity Catalog**. El pipeline ingesta datos logísticos multi-día, aplica reglas automatizadas de calidad de datos, rastrea tarifas históricas de proveedores mediante **SCD Tipo 2** y calcula KPIs clave de cadena de suministro (**PPV** y **OTIF**).

---

## 🏗️ Architecture & Business KPIs / Arquitectura y KPIs de Negocio

```text
[Synthetic CSV Data: Day 1 & Day 2] 
       │
       ▼ (Unity Catalog Volumes: /Volumes/workspace/supply_bronze/raw_files/)
┌──────────────────────────────────────────────────────────────────────┐
│ 🥉 BRONZE LAYER (workspace.supply_bronze)                            │
│ • Incremental ingestion via Auto Loader (cloudFiles)                 │
│ • Schema inference & ingestion audit metadata (_metadata.file_path)  │
└──────────────────────────────────────────────────────────────────────┘
       │
       ▼ (PySpark Deduplication, Cleansing & Delta MERGE)
┌──────────────────────────────────────────────────────────────────────┐
│ 🥈 SILVER LAYER (workspace.supply_silver)                            │
│ • Deterministic deduplication via Window Functions (row_number)      │
│ • Country anomaly remediation ('pais_invalido' / Hamburg -> Germany) │
│ • Financial & Logistics enrichment: PPV & OTIF calculation           │
│ • SCD Type 2 Dimension for Supplier Rate History (Delta MERGE)       │
│ • Liquid Clustering (CLUSTER BY), Time Travel & Unity Catalog RLS    │
└──────────────────────────────────────────────────────────────────────┘
       │
       ▼ (Aggregations, Window Functions & Lakeflow DLT)
┌──────────────────────────────────────────────────────────────────────┐
│ 🥇 GOLD LAYER (workspace.supply_gold)                                │
│ • Supplier PPV & OTIF Scorecard (gold_kpis_proveedores_ppv)          │
│ • Monthly Freight & Transit Efficiency (gold_desempeno_transporte)   │
│ • Declarative ETL Pipeline via Lakeflow (Streaming Tables & MVs)     │
└──────────────────────────────────────────────────────────────────────┘
```

### 📊 Core Supply Chain Metrics / Métricas Clave Implementadas
* **PPV (Purchase Price Variance / Variación del Precio de Compra):** `(Costo_Unitario_Real - Costo_Unitario_Estandar) * Cantidad` — Measures favorable cost savings vs. unfavorable supplier price overruns / Mide ahorros favorables frente a sobrecostos desfavorables por proveedor.
* **OTIF (On-Time In-Full / Entregas a Tiempo):** Tracks delivery compliance comparing `Fecha_Entrega_Real` against `Fecha_Entrega_Estimada` across transport modes (`Maritimo`, `Aereo`, `Terrestre`, `Ferroviario`) / Evalúa el cumplimiento de entregas por método de transporte.

---

## 📚 Project Modules / Módulos del Proyecto

| # | Module / Módulo | Tech & Concepts / Tecnologías y Conceptos | Description / Descripción |
| :--- | :--- | :--- | :--- |
| **00** | `scripts/00_generate_supply_chain_day1.py`<br>`scripts/00_generate_supply_chain_day2.py` | Python, Pandas, PySpark | Generates 1,000 initial shipments (Day 1) + 200 new orders & 40 CDC status updates (Day 2) / Genera 1,000 envíos iniciales (Día 1) + 200 nuevos y 40 actualizaciones CDC (Día 2). |
| **01** | `notebooks/01_setup_unity_catalog_volumes` | Unity Catalog SQL | Creates `supply_bronze`, `supply_silver`, `supply_gold` schemas and managed storage Volumes / Crea esquemas Medallion y Volúmenes administrados. |
| **02** | `notebooks/02_bronze_autoloader_ingestion` | Auto Loader (`cloudFiles`), `availableNow` | Idempotent incremental CSV ingestion with RocksDB checkpointing / Ingesta incremental idempotente con checkpoints. |
| **03** | `notebooks/03_silver_cleansing_ppv_otif` | PySpark Window, `datediff`, `DecimalType` | Deduplicates records, fixes corrupted country names, and calculates PPV & OTIF / Deduplica registros, remedia países corruptos y calcula PPV y OTIF. |
| **04** | `notebooks/04_silver_cdc_merge_scd2` | Delta `MERGE`, SCD Type 2 | Tracks historical supplier rate changes (`fecha_inicio_vigencia`, `es_registro_actual`) / Rastrea el historial de cambios de tarifas de proveedores. |
| **05** | `notebooks/05_gold_business_aggregates` | PySpark Aggregations, `try_divide` | Builds executive scorecards by supplier and monthly transport performance / Construye scorecards ejecutivos por proveedor y desempeño mensual de transporte. |
| **06** | `notebooks/06_liquid_clustering_optimization` | Liquid Clustering (`CLUSTER BY`), `OPTIMIZE` | Physical data layout optimization for multi-column Data Skipping / Optimización física de archivos para acelerar consultas. |
| **07** | `notebooks/07_delta_time_travel_recovery` | `DESCRIBE HISTORY`, `VERSION AS OF`, `RESTORE` | Audits transaction logs and recovers accidentally deleted regional data / Audita logs transaccionales y recupera datos borrados por error. |
| **08** | `notebooks/08_delta_vacuum_storage_cleanup` | `VACUUM ... DRY RUN`, FinOps | Manages storage retention and purges unreferenced Parquet files / Gestiona retención y limpieza de archivos huérfanos para optimizar costos. |
| **09** | `notebooks/09_governance_row_column_security` | Unity Catalog RLS & Column Masks | Enforces Row-Level Security by region and masks sensitive unit/total costs / Aplica seguridad a nivel de fila por región y enmascara costos confidenciales. |
| **10** | `notebooks/10_analytical_window_functions` | `dense_rank`, `lag`, `rowsBetween` | Computes regional supplier rankings, MoM growth, YTD spend, and 3-order moving averages / Calcula rankings regionales, crecimiento MoM, acumulado YTD y promedios móviles. |
| **11** | `notebooks/11_lakeflow_declarative_pipelines.py` | Lakeflow DLT (`@dp.table`, Expectations) | End-to-end declarative pipeline with real-time data quality constraints (`@dp.expect_or_drop`) / Pipeline declarativo con reglas de calidad en tiempo real. |

---

## 📂 Repository Structure / Estructura del Repositorio

```text
databricks-supply-chain-medallion/
├── 📂 scripts/
│   ├── 00_generate_supply_chain_day1.py
│   └── 00_generate_supply_chain_day2.py
├── 📂 notebooks/
│   ├── 01_setup_unity_catalog_volumes
│   ├── 02_bronze_autoloader_ingestion
│   ├── 03_silver_cleansing_ppv_otif
│   ├── 04_silver_cdc_merge_scd2
│   ├── 05_gold_business_aggregates
│   ├── 06_liquid_clustering_optimization
│   ├── 07_delta_time_travel_recovery
│   ├── 08_delta_vacuum_storage_cleanup
│   ├── 09_governance_row_column_security
│   ├── 10_analytical_window_functions
│   └── 11_lakeflow_declarative_pipelines.py
├── 📂 images/
│   └── lakeflow_dlt_dag.png
└── README.md
```

---

## 🚀 How to Reproduce / Cómo Reproducirlo

1. **Clone via Databricks Git Folders / Clonar en Databricks:** Link this repository inside your Databricks Workspace (`Workspace > Create > Git folder`).
2. **Initialize Unity Catalog / Inicializar Catálogo:** Run `notebooks/01_setup_unity_catalog_volumes` to create the schemas and raw volume.
3. **Generate Multi-Day Datasets / Generar Datos:** Execute `scripts/00_generate_supply_chain_day1.py` followed by `scripts/00_generate_supply_chain_day2.py`.
4. **Run Medallion Notebooks / Ejecutar Módulos:** Run notebooks `02` through `10` sequentially to build and optimize the Delta tables.
5. **Run Lakeflow Pipeline / Ejecutar Pipeline Declarativo:** Create an ETL Pipeline in **Jobs & Pipelines** pointing to `notebooks/11_lakeflow_declarative_pipelines.py` and click **Start**.

---

## 📸 Pipeline Execution & Lineage / Ejecución y Linaje

![Lakeflow Declarative Pipeline DAG](images/lakeflow_dlt_dag.png)
