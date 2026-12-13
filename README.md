# 🚚 Databricks Supply Chain Lakehouse (Medallion Architecture)

🌐 **Language / Idioma:** [English](#-english-version) | [Español](#-versión-en-español)

---

## 🇺🇸 English Version

End-to-end **Data Engineering & Analytics** project built on **Databricks** and **Delta Lake**, implementing a multi-layered **Medallion Architecture** (`Bronze → Silver → Gold`) governed by **Unity Catalog**. The pipeline ingests multi-day logistics data, enforces automated data quality rules, tracks historical supplier pricing via **SCD Type 2**, and computes core supply chain KPIs (**PPV** and **OTIF**).

### 🏗️ Architecture & Business KPIs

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

#### 📊 Core Supply Chain Metrics Implemented
* **PPV (Purchase Price Variance):** `(Actual_Unit_Cost - Standard_Unit_Cost) * Quantity` — Measures favorable cost savings vs. unfavorable supplier price overruns across periods.
* **OTIF (On-Time In-Full):** Tracks delivery compliance comparing `Actual_Delivery_Date` against `Estimated_Delivery_Date` across transport modes (`Maritime`, `Air`, `Road`, `Rail`).

### 📚 Project Modules

| # | Module | Tech & Concepts | Description |
| :--- | :--- | :--- | :--- |
| **00** | `scripts/00_generate_supply_chain_day1.py`<br>`scripts/00_generate_supply_chain_day2.py` | Python, Pandas, PySpark | Generates 1,000 initial shipments (Day 1) + 200 new orders & 40 CDC status updates (Day 2). |
| **01** | `notebooks/01_setup_unity_catalog_volumes` | Unity Catalog SQL | Creates `supply_bronze`, `supply_silver`, `supply_gold` schemas and managed storage Volumes. |
| **02** | `notebooks/02_bronze_autoloader_ingestion` | Auto Loader (`cloudFiles`), `availableNow` | Idempotent incremental CSV ingestion with RocksDB checkpointing. |
| **03** | `notebooks/03_silver_cleansing_ppv_otif` | PySpark Window, `datediff`, `DecimalType` | Deduplicates records, remediates corrupted country names, and calculates PPV & OTIF. |
| **04** | `notebooks/04_silver_cdc_merge_scd2` | Delta `MERGE`, SCD Type 2 | Tracks historical supplier rate changes (`fecha_inicio_vigencia`, `es_registro_actual`). |
| **05** | `notebooks/05_gold_business_aggregates` | PySpark Aggregations, `try_divide` | Builds executive scorecards by supplier and monthly transport performance. |
| **06** | `notebooks/06_liquid_clustering_optimization` | Liquid Clustering (`CLUSTER BY`), `OPTIMIZE` | Physical data layout optimization for multi-column Data Skipping. |
| **07** | `notebooks/07_delta_time_travel_recovery` | `DESCRIBE HISTORY`, `VERSION AS OF`, `RESTORE` | Audits transaction logs and recovers accidentally deleted regional data. |
| **08** | `notebooks/08_delta_vacuum_storage_cleanup` | `VACUUM ... DRY RUN`, FinOps | Manages storage retention and purges unreferenced Parquet files to optimize costs. |
| **09** | `notebooks/09_governance_row_column_security` | Unity Catalog RLS & Column Masks | Enforces Row-Level Security by region and masks sensitive unit/total costs. |
| **10** | `notebooks/10_analytical_window_functions` | `dense_rank`, `lag`, `rowsBetween` | Computes regional supplier rankings, MoM growth, YTD spend, and 3-order moving averages. |
| **11** | `notebooks/11_lakeflow_declarative_pipelines.py` | Lakeflow DLT (`@dp.table`, Expectations) | End-to-end declarative pipeline with real-time data quality constraints (`@dp.expect_or_drop`). |

### 📂 Repository Structure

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

### 🚀 How to Reproduce

1. **Clone via Databricks Git Folders:** Link this repository inside your Databricks Workspace (`Workspace > Create > Git folder`).
2. **Initialize Unity Catalog:** Run `notebooks/01_setup_unity_catalog_volumes` to create the schemas and raw volume.
3. **Generate Multi-Day Datasets:** Execute `scripts/00_generate_supply_chain_day1.py` followed by `scripts/00_generate_supply_chain_day2.py`.
4. **Run Medallion Notebooks:** Run notebooks `02` through `10` sequentially to build, optimize, and govern the Delta tables.
5. **Run Lakeflow Pipeline:** Create an ETL Pipeline in **Jobs & Pipelines** pointing to `notebooks/11_lakeflow_declarative_pipelines.py` and click **Run pipeline**.

### 📸 Pipeline Execution & Lineage

![Lakeflow Declarative Pipeline DAG](images/lakeflow_dlt_dag.png)

---
---

## 🇲🇽 Versión en Español

Proyecto integral de **Ingeniería de Datos y Analítica** construido en **Databricks** y **Delta Lake**, implementando una **Arquitectura Medallion** (`Bronze → Silver → Gold`) gobernada mediante **Unity Catalog**. El pipeline ingesta datos logísticos multi-día, aplica reglas automatizadas de calidad de datos, rastrea tarifas históricas de proveedores mediante **SCD Tipo 2** y calcula KPIs clave de cadena de suministro (**PPV** y **OTIF**).

### 🏗️ Arquitectura y KPIs de Negocio

```text
[Datos Sintéticos CSV: Día 1 y Día 2] 
       │
       ▼ (Volúmenes en Unity Catalog: /Volumes/workspace/supply_bronze/raw_files/)
┌──────────────────────────────────────────────────────────────────────┐
│ 🥉 CAPA BRONZE (workspace.supply_bronze)                             │
│ • Ingesta incremental mediante Auto Loader (cloudFiles)              │
│ • Inferencia de esquema y metadatos de auditoría (_metadata.file_path)│
└──────────────────────────────────────────────────────────────────────┘
       │
       ▼ (Deduplicación PySpark, Limpieza y Delta MERGE)
┌──────────────────────────────────────────────────────────────────────┐
│ 🥈 CAPA SILVER (workspace.supply_silver)                             │
│ • Deduplicación determinística con Window Functions (row_number)     │
│ • Remediación de anomalías ('pais_invalido' / Hamburg -> Germany)    │
│ • Enriquecimiento financiero y logístico: cálculo de PPV y OTIF      │
│ • Dimensión SCD Tipo 2 para historial de tarifas (Delta MERGE)       │
│ • Liquid Clustering (CLUSTER BY), Time Travel y RLS en Unity Catalog │
└──────────────────────────────────────────────────────────────────────┘
       │
       ▼ (Agregaciones, Window Functions y Lakeflow DLT)
┌──────────────────────────────────────────────────────────────────────┐
│ 🥇 CAPA GOLD (workspace.supply_gold)                                 │
│ • Scorecard de Proveedores PPV y OTIF (gold_kpis_proveedores_ppv)    │
│ • Eficiencia Mensual de Flete y Tránsito (gold_desempeno_transporte) │
│ • Pipeline Declarativo ETL con Lakeflow (Streaming Tables y MVs)     │
└──────────────────────────────────────────────────────────────────────┘
```

#### 📊 Métricas Clave de Supply Chain Implementadas
* **PPV (Purchase Price Variance / Variación del Precio de Compra):** `(Costo_Unitario_Real - Costo_Unitario_Estandar) * Cantidad` — Mide ahorros favorables frente a sobrecostos desfavorables por proveedor entre periodos.
* **OTIF (On-Time In-Full / Entregas a Tiempo):** Evalúa el cumplimiento de entregas comparando `Fecha_Entrega_Real` contra `Fecha_Entrega_Estimada` por método de transporte (`Marítimo`, `Aéreo`, `Terrestre`, `Ferroviario`).

### 📚 Módulos del Proyecto

| # | Módulo | Tecnologías y Conceptos | Descripción |
| :--- | :--- | :--- | :--- |
| **00** | `scripts/00_generate_supply_chain_day1.py`<br>`scripts/00_generate_supply_chain_day2.py` | Python, Pandas, PySpark | Genera 1,000 envíos iniciales (Día 1) + 200 órdenes nuevas y 40 actualizaciones CDC (Día 2). |
| **01** | `notebooks/01_setup_unity_catalog_volumes` | Unity Catalog SQL | Crea los esquemas `supply_bronze`, `supply_silver`, `supply_gold` y Volúmenes administrados. |
| **02** | `notebooks/02_bronze_autoloader_ingestion` | Auto Loader (`cloudFiles`), `availableNow` | Ingesta incremental idempotente de CSV con gestión de checkpoints en RocksDB. |
| **03** | `notebooks/03_silver_cleansing_ppv_otif` | PySpark Window, `datediff`, `DecimalType` | Deduplica registros, remedia países corruptos y calcula los indicadores PPV y OTIF. |
| **04** | `notebooks/04_silver_cdc_merge_scd2` | Delta `MERGE`, SCD Tipo 2 | Rastrea el historial de cambios de tarifas de proveedores (`fecha_inicio_vigencia`, `es_registro_actual`). |
| **05** | `notebooks/05_gold_business_aggregates` | Agregaciones PySpark, `try_divide` | Construye scorecards ejecutivos por proveedor y desempeño mensual por transporte. |
| **06** | `notebooks/06_liquid_clustering_optimization` | Liquid Clustering (`CLUSTER BY`), `OPTIMIZE` | Optimización física de datos en disco para acelerar consultas mediante Data Skipping. |
| **07** | `notebooks/07_delta_time_travel_recovery` | `DESCRIBE HISTORY`, `VERSION AS OF`, `RESTORE` | Audita logs transaccionales y recupera registros regionales eliminados por error. |
| **08** | `notebooks/08_delta_vacuum_storage_cleanup` | `VACUUM ... DRY RUN`, FinOps | Gestiona la retención y limpia archivos Parquet huérfanos para reducir costos de almacenamiento. |
| **09** | `notebooks/09_governance_row_column_security` | Unity Catalog RLS y Column Masks | Aplica seguridad a nivel de fila por región y enmascara costos unitarios/totales confidenciales. |
| **10** | `notebooks/10_analytical_window_functions` | `dense_rank`, `lag`, `rowsBetween` | Calcula rankings regionales, crecimiento mensual (MoM), acumulado anual (YTD) y promedios móviles de 3 órdenes. |
| **11** | `notebooks/11_lakeflow_declarative_pipelines.py` | Lakeflow DLT (`@dp.table`, Expectations) | Pipeline declarativo de extremo a extremo con reglas de calidad en tiempo real (`@dp.expect_or_drop`). |

### 📂 Estructura del Repositorio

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

### 🚀 Cómo Reproducirlo

1. **Clonar en Databricks Git Folders:** Vincula este repositorio dentro de tu espacio de trabajo en Databricks (`Workspace > Create > Git folder`).
2. **Inicializar Unity Catalog:** Ejecuta `notebooks/01_setup_unity_catalog_volumes` para crear los esquemas y el volumen de archivos crudos.
3. **Generar Datasets Multi-Día:** Ejecuta `scripts/00_generate_supply_chain_day1.py` y posteriormente `scripts/00_generate_supply_chain_day2.py`.
4. **Ejecutar Módulos Medallion:** Corre secuencialmente los notebooks del `02` al `10` para construir, optimizar y asegurar las tablas Delta.
5. **Ejecutar Pipeline Declarativo (Lakeflow):** Crea un pipeline ETL en **Jobs & Pipelines** apuntando a `notebooks/11_lakeflow_declarative_pipelines.py` y haz clic en **Run pipeline**.

### 📸 Ejecución del Pipeline y Linaje

![Lakeflow Declarative Pipeline DAG](images/lakeflow_dlt_dag.png)
