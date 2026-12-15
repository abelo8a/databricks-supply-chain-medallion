# 🚚 Databricks Supply Chain Lakehouse (Medallion Architecture)

🌐 **Language / Idioma:** [English](#-english-version) | [Español](#-versión-en-español)

---

## 🇺🇸 English Version

End-to-end **Data Engineering & Analytics** project built on **Databricks** and **Delta Lake**, implementing a multi-layered **Medallion Architecture** (`Bronze → Silver → Gold`) governed by **Unity Catalog**. The pipeline ingests multi-day logistics data, enforces automated data quality rules, tracks historical supplier pricing via **SCD Type 2**, and computes core supply chain KPIs (**PPV** and **OTIF**).

## 🏗️ Architecture & Business KPIs

The data pipeline processes synthetic supply chain records with intentional anomalies through a full Medallion lifecycle in Databricks, covering ingestion, SCD Type 2 history, governance, and declarative orchestration:

```mermaid
flowchart TD
    %% Styles
    classDef raw fill:#f4f4f4,stroke:#666,stroke-width:1px,color:#000;
    classDef bronze fill:#cd7f32,stroke:#8b4513,stroke-width:2px,color:#fff;
    classDef silver fill:#c0c0c0,stroke:#708090,stroke-width:2px,color:#000;
    classDef gold fill:#ffd700,stroke:#b8860b,stroke-width:2px,color:#000;
    classDef ops fill:#e1f5fe,stroke:#0288d1,stroke-width:1.5px,color:#000;

    subgraph S1 ["1. Synthetic Data Generation (Unity Catalog Volumes)"]
        M00A["00_generate_supply_chain_day1.ipynb<br/>(1,000 initial orders + anomalies)"]:::raw
        M00B["00_generate_supply_chain_day2.ipynb<br/>(Incremental load + CDC updates)"]:::raw
    end

    subgraph S2 ["2. Bronze Layer (workspace.supply_bronze)"]
        M02["02_bronze_autoloader_ingestion.ipynb<br/>(Auto Loader cloudFiles + _metadata.file_path)"]:::bronze
    end

    subgraph S3 ["3. Silver Layer (workspace.supply_silver)"]
        M03["03_silver_cleansing_ppv_udf.ipynb<br/>(Deduplication, 'pais_invalido' fix, PPV & OTIF)"]:::silver
        M04["04_silver_cdc_merge_scd2.ipynb<br/>(SCD Type 2 Supplier Rate History via MERGE)"]:::silver
    end

    subgraph S4 ["4. Gold Layer (workspace.supply_gold)"]
        M05["05_gold_business_aggregates.ipynb<br/>(gold_kpis_proveedores_ppv & gold_desempeno_transporte)"]:::gold
        M10["10_analytical_window_functions.ipynb<br/>(Supplier rankings, moving averages, LAG/LEAD)"]:::gold
    end

    subgraph S5 ["5. Optimization, Governance & Orchestration"]
        direction LR
        M06["06_liquid_clustering<br/>(CLUSTER BY layout)"]:::ops
        M07["07_delta_time_travel<br/>(History & Restore)"]:::ops
        M08["08_delta_vacuum<br/>(Storage cleanup)"]:::ops
        M09["09_governance_security<br/>(Unity Catalog RLS & Masking)"]:::ops
        M11["11_lakeflow_pipelines.py<br/>(Streaming Tables & MVs)"]:::ops
    end

    M00A & M00B -->|"/Volumes/workspace/supply_bronze/raw_files/"| M02
    M02 --> M03
    M03 --> M04
    M04 --> M05
    M04 --> M10
    S4 -.-> S5
```

### 📋 Module Breakdown

| Stage | Notebook / Script | Technical Implementation & Business Logic |
| :--- | :--- | :--- |
| **Landing** | `00_generate_supply_chain_day1.ipynb` | Generates initial CSV dataset (1,000 orders with real companies, standard vs. actual prices, and intentional anomalies). |
| **Landing** | `00_generate_supply_chain_day2.ipynb` | Generates Day 2 incremental CSV data to simulate new orders and status updates in `/Volumes/workspace/supply_bronze/raw_files/`. |
| **Bronze** | `02_bronze_autoloader_ingestion.ipynb` | Incremental ingestion into `workspace.supply_bronze` via **Auto Loader** (`cloudFiles`) with schema inference and `_metadata.file_path` audit tracking. |
| **Silver** | `03_silver_cleansing_ppv_udf.ipynb` | Deterministic deduplication (`row_number`), country anomaly remediation (`pais_invalido` / Hamburg $\rightarrow$ Germany), and **PPV & OTIF** enrichment. |
| **Silver** | `04_silver_cdc_merge_scd2.ipynb` | Maintains **SCD Type 2** dimension history for Supplier Rates using **Delta MERGE** (`workspace.supply_silver`). |
| **Gold** | `05_gold_business_aggregates.ipynb` | Builds executive KPI tables (`gold_kpis_proveedores_ppv` and `gold_desempeno_transporte`) in `workspace.supply_gold`. |
| **Optimiz.** | `06_liquid_clustering_optimization.ipynb` | Optimizes physical data layout using **Liquid Clustering** (`CLUSTER BY`). |
| **Delta Ops** | `07_delta_time_travel_recovery.ipynb` | Demonstrates version auditing (`DESCRIBE HISTORY`) and point-in-time recovery (`RESTORE`). |
| **Delta Ops** | `08_delta_vacuum_storage_cleanup.ipynb` | Runs `VACUUM` to purge unreferenced files and optimize cloud storage costs. |
| **Governance** | `09_governance_row_column_security.ipynb` | Enforces fine-grained access control via **Unity Catalog** Row-Level Security (RLS) and Column Masking. |
| **Analytics** | `10_analytical_window_functions.ipynb` | Computes advanced supply chain metrics using SQL/PySpark **Window Functions**. |
| **Orchestr.** | `11_lakeflow_declarative_pipelines.py` | Consolidates the end-to-end ETL flow using **Lakeflow Declarative Pipelines** (Streaming Tables & Materialized Views). |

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

## 📊 Executive Dashboard (Power BI)

The Silver/Gold Delta tables are connected to **Power BI Desktop** using a Star Schema (`envios_limpios` + `dim_tarifas_proveedores_scd2`) with custom **DAX measures** (`RANKX`, `CALCULATE`, `ALL`) to monitor Purchase Price Variance (**PPV**) and On-Time Delivery (**OTD**).

![Supply Chain Control Tower](images/supply_chain_dashboard.png)

### 📐 DAX Measures & Data Modeling

The report implements a **Star Schema** linking the fact table (`envios_limpios`) with the active records (`es_registro_actual = True`) of the SCD Type 2 supplier rate dimension (`dim_tarifas_proveedores_scd2`) via a composite key (`proveedor|producto|region`). All metrics are organized in a dedicated `_Medidas` table across four display folders:

* **01. Costs & PPV (`Costos y PPV`)**
  * `Gasto Total Real`: Total actual procurement spend (`SUM`).
  * `Gasto Estandar Base`: Baseline standard cost (`[Gasto Total Real] - [PPV Total ($)]`).
  * `PPV Total ($)`: Net Purchase Price Variance in currency (`SUM`).
  * `PPV (%)`: Percentage price variance against standard cost (`DIVIDE`).
  * `Costo Promedio por Orden`: Average spend per shipment (`DIVIDE`).
* **02. Service Level (`Nivel de Servicio - OTD`)**
  * `% On-Time (OTD)`: Percentage of shipments delivered on or before the promised date (`CALCULATE` + `DIVIDE`).
  * `% OTD Global`: Company-wide OTD benchmark unaffected by row-level filters (`CALCULATE` + `ALL`).
  * `Desviacion vs OTD Global`: Variance in percentage points between a specific supplier/region and the global average.
* **03. Volume & Risk (`Volumen y Riesgo`)**
  * `Total Ordenes`: Total unique shipments (`DISTINCTCOUNT`).
  * `Ordenes con Sobrecosto`: Count of orders with unfavorable price variance (`ppv_monto > 0`).
  * `% Ordenes con Sobrecosto`: Share of total orders experiencing cost overruns.
* **04. Rankings**
  * `Ranking Sobrecosto Proveedor`: Dynamic supplier ranking by unfavorable PPV within the active filter context (`RANKX` + `ISINSCOPE` + `ALL`).

---
---

## 🇲🇽 Versión en Español

Proyecto integral de **Ingeniería de Datos y Analítica** construido en **Databricks** y **Delta Lake**, implementando una **Arquitectura Medallion** (`Bronze → Silver → Gold`) gobernada mediante **Unity Catalog**. El pipeline ingesta datos logísticos multi-día, aplica reglas automatizadas de calidad de datos, rastrea tarifas históricas de proveedores mediante **SCD Tipo 2** y calcula KPIs clave de cadena de suministro (**PPV** y **OTIF**).

## 🏗️ Arquitectura y KPIs de Negocio

El pipeline procesa registros sintéticos de cadena de suministro con anomalías intencionales a través de un ciclo de vida completo bajo arquitectura Medallion en Databricks, abarcando ingesta incremental, historial SCD Tipo 2, gobernanza y orquestación declarativa:

```mermaid
flowchart TD
    %% Estilos
    classDef raw fill:#f4f4f4,stroke:#666,stroke-width:1px,color:#000;
    classDef bronze fill:#cd7f32,stroke:#8b4513,stroke-width:2px,color:#fff;
    classDef silver fill:#c0c0c0,stroke:#708090,stroke-width:2px,color:#000;
    classDef gold fill:#ffd700,stroke:#b8860b,stroke-width:2px,color:#000;
    classDef ops fill:#e1f5fe,stroke:#0288d1,stroke-width:1.5px,color:#000;

    subgraph S1 ["1. Generación de Datos Sintéticos (Unity Catalog Volumes)"]
        M00A["00_generate_supply_chain_day1.ipynb<br/>(1,000 órdenes iniciales + anomalías)"]:::raw
        M00B["00_generate_supply_chain_day2.ipynb<br/>(Carga incremental + actualizaciones CDC)"]:::raw
    end

    subgraph S2 ["2. Capa Bronze (workspace.supply_bronze)"]
        M02["02_bronze_autoloader_ingestion.ipynb<br/>(Auto Loader cloudFiles + _metadata.file_path)"]:::bronze
    end

    subgraph S3 ["3. Capa Silver (workspace.supply_silver)"]
        M03["03_silver_cleansing_ppv_udf.ipynb<br/>(Deduplicación, corrección 'pais_invalido', PPV y OTIF)"]:::silver
        M04["04_silver_cdc_merge_scd2.ipynb<br/>(Historial de tarifas SCD Tipo 2 vía MERGE)"]:::silver
    end

    subgraph S4 ["4. Capa Gold (workspace.supply_gold)"]
        M05["05_gold_business_aggregates.ipynb<br/>(gold_kpis_proveedores_ppv y gold_desempeno_transporte)"]:::gold
        M10["10_analytical_window_functions.ipynb<br/>(Rankings de proveedores, promedios móviles, LAG/LEAD)"]:::gold
    end

    subgraph S5 ["5. Optimización, Gobernanza y Orquestación"]
        direction LR
        M06["06_liquid_clustering<br/>(Diseño físico CLUSTER BY)"]:::ops
        M07["07_delta_time_travel<br/>(Historial y Restore)"]:::ops
        M08["08_delta_vacuum<br/>(Limpieza de almacenamiento)"]:::ops
        M09["09_governance_security<br/>(Unity Catalog RLS y Masking)"]:::ops
        M11["11_lakeflow_pipelines.py<br/>(Streaming Tables y MVs)"]:::ops
    end

    M00A & M00B -->|"/Volumes/workspace/supply_bronze/raw_files/"| M02
    M02 --> M03
    M03 --> M04
    M04 --> M05
    M04 --> M10
    S4 -.-> S5
```

### 📋 Desglose de Módulos

| Etapa | Notebook / Script | Implementación Técnica y Lógica de Negocio |
| :--- | :--- | :--- |
| **Landing** | `00_generate_supply_chain_day1.ipynb` | Genera el dataset CSV inicial (1,000 órdenes con empresas reales, precios estándar vs. reales y anomalías intencionales). |
| **Landing** | `00_generate_supply_chain_day2.ipynb` | Genera los datos incrementales del Día 2 para simular nuevas órdenes y cambios de estado en `/Volumes/workspace/supply_bronze/raw_files/`. |
| **Bronze** | `02_bronze_autoloader_ingestion.ipynb` | Ingesta incremental hacia `workspace.supply_bronze` mediante **Auto Loader** (`cloudFiles`) con inferencia de esquema y auditoría `_metadata.file_path`. |
| **Silver** | `03_silver_cleansing_ppv_udf.ipynb` | Deduplicación determinista (`row_number`), remediación de anomalías de país (`pais_invalido` / Hamburg $\rightarrow$ Germany) y cálculo de **PPV y OTIF**. |
| **Silver** | `04_silver_cdc_merge_scd2.ipynb` | Mantiene el historial dimensional **SCD Tipo 2** para tarifas de proveedores mediante **Delta MERGE** (`workspace.supply_silver`). |
| **Gold** | `05_gold_business_aggregates.ipynb` | Construye las tablas ejecutivas de KPIs (`gold_kpis_proveedores_ppv` y `gold_desempeno_transporte`) en `workspace.supply_gold`. |
| **Optimiz.** | `06_liquid_clustering_optimization.ipynb` | Optimiza el almacenamiento físico de los datos utilizando **Liquid Clustering** (`CLUSTER BY`). |
| **Delta Ops** | `07_delta_time_travel_recovery.ipynb` | Demuestra auditoría de versiones (`DESCRIBE HISTORY`) y recuperación ante errores en el tiempo (`RESTORE`). |
| **Delta Ops** | `08_delta_vacuum_storage_cleanup.ipynb` | Ejecuta `VACUUM` para purgar archivos huérfanos y optimizar costos de almacenamiento en la nube. |
| **Gobernanza** | `09_governance_row_column_security.ipynb` | Aplica control de acceso granular mediante **Unity Catalog** con seguridad a nivel de fila (RLS) y enmascaramiento de columnas. |
| **Analítica** | `10_analytical_window_functions.ipynb` | Calcula métricas avanzadas de cadena de suministro usando **Window Functions** en SQL/PySpark. |
| **Orquest.** | `11_lakeflow_declarative_pipelines.py` | Consolida el flujo ETL de extremo a extremo usando **Lakeflow Declarative Pipelines** (Streaming Tables y Materialized Views). |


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

## 📊 Dashboard Ejecutivo (Power BI)

Las tablas Delta de Silver/Gold están conectadas a **Power BI Desktop** mediante un esquema estrella (`envios_limpios` + `dim_tarifas_proveedores_scd2`) con **medidas DAX** personalizadas (`RANKX`, `CALCULATE`, `ALL`) para monitorear la varianza de precio de compra (**PPV**) y entregas a tiempo (**OTD**).

![Supply Chain Control Tower](images/supply_chain_dashboard.png)

### 📐 Medidas DAX y Modelado de Datos

El reporte implementa un **Esquema en Estrella (Star Schema)** que conecta la tabla de hechos (`envios_limpios`) con los registros vigentes (`es_registro_actual = True`) de la dimensión SCD Tipo 2 de tarifas (`dim_tarifas_proveedores_scd2`) mediante una llave compuesta (`proveedor|producto|region`). Todas las métricas están organizadas en una tabla dedicada (`_Medidas`) dividida en cuatro carpetas:

* **01. Costos y PPV**
  * `Gasto Total Real`: Gasto total real de adquisiciones (`SUM`).
  * `Gasto Estandar Base`: Costo estándar presupuestado (`[Gasto Total Real] - [PPV Total ($)]`).
  * `PPV Total ($)`: Varianza neta de precio de compra en moneda (`SUM`).
  * `PPV (%)`: Porcentaje de desviación de precio respecto al costo estándar (`DIVIDE`).
  * `Costo Promedio por Orden`: Ticket o gasto promedio por envío (`DIVIDE`).
* **02. Nivel de Servicio (OTD)**
  * `% On-Time (OTD)`: Porcentaje de envíos entregados en o antes de la fecha prometida (`CALCULATE` + `DIVIDE`).
  * `% OTD Global`: Promedio global de puntualidad de toda la operación, independiente de los filtros de fila (`CALCULATE` + `ALL`).
  * `Desviacion vs OTD Global`: Diferencia en puntos porcentuales de un proveedor o región frente al promedio global.
* **03. Volumen y Riesgo**
  * `Total Ordenes`: Conteo de envíos únicos (`DISTINCTCOUNT`).
  * `Ordenes con Sobrecosto`: Cantidad de órdenes con varianza desfavorable de precio (`ppv_monto > 0`).
  * `% Ordenes con Sobrecosto`: Proporción del total de órdenes que presentaron sobrecosto.
* **04. Rankings**
  * `Ranking Sobrecosto Proveedor`: Ranking dinámico de proveedores según el monto de sobrecosto generado en el contexto filtrado (`RANKX` + `ISINSCOPE` + `ALL`).


