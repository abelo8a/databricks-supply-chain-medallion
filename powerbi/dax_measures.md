# 📊 Supply Chain Control Tower — Power BI \& DAX Documentation

This folder contains the executive Power BI report (`supply\_chain\_control\_tower.pbix`) connected to the **Databricks Lakehouse** (`workspace.supply\_silver`), along with the full catalog of DAX measures and data modeling specifications.

\---

## 🏗️ Data Model \& Star Schema

The report implements a **Star Schema** (`1:\*` single-direction relationship) using **Import** storage mode:

* **Fact Table (`envios\_limpios`):** Clean, deduplicated shipment-level records enriched with Purchase Price Variance (**PPV**) and On-Time Delivery (**OTD**) flags.
* **Dimension Table (`dim\_tarifas\_proveedores\_scd2`):** Slowly Changing Dimension (Type 2) filtered in Power Query to active rates only (`es\_registro\_actual = True`).
* **Composite Join Key (`llave\_tarifa`):** Created in Power Query on both tables (`\[proveedor] \& "|" \& \[producto] \& "|" \& \[region]`) to guarantee a clean `1:\*` cardinality without many-to-many ambiguity.
* **Measures Table (`\_Medidas`):** Dedicated calculation table organized into four display folders.

\---

## 📐 DAX Measures Catalog (`\_Medidas`)

### 01\. Costos y PPV (Costs \& Purchase Price Variance)

```dax
Gasto Total Real = 
SUM('`workspace` `supply\_silver` `envios\_limpios`'\[costo\_total\_real])
```

* **Format:** Currency (`$`, 2 decimals)
* **Business Purpose:** Total actual procurement spend across selected shipments.

```dax
PPV Total ($) = 
SUM('`workspace` `supply\_silver` `envios\_limpios`'\[ppv\_monto])
```

* **Format:** Currency (`$`, 2 decimals)
* **Business Purpose:** Net Purchase Price Variance (`Actual Cost - Standard Cost`). Positive values indicate cost overruns; negative values indicate savings.

```dax
Gasto Estandar Base = 
\[Gasto Total Real] - \[PPV Total ($)]
```

* **Format:** Currency (`$`, 2 decimals)
* **Business Purpose:** Baseline standard cost expected before supplier price deviations.

```dax
PPV (%) = 
DIVIDE(\[PPV Total ($)], \[Gasto Estandar Base], 0)
```

* **Format:** Percentage (`%`, 1 decimal)
* **Business Purpose:** Relative price variance impact against the baseline budget.

```dax
Costo Promedio por Orden = 
DIVIDE(\[Gasto Total Real], \[Total Ordenes], 0)
```

* **Format:** Currency (`$`, 2 decimals)
* **Business Purpose:** Average actual spend per shipment order.

\---

### 02\. Nivel de Servicio - OTD (Service Level)

```dax
% On-Time (OTD) = 
DIVIDE(
    CALCULATE(
        COUNTROWS('`workspace` `supply\_silver` `envios\_limpios`'),
        '`workspace` `supply\_silver` `envios\_limpios`'\[es\_on\_time] = TRUE()
    ),
    COUNTROWS('`workspace` `supply\_silver` `envios\_limpios`'),
    0
)
```

* **Format:** Percentage (`%`, 1 decimal)
* **Business Purpose:** Percentage of orders delivered on or before the promised delivery date.

```dax
% OTD Global = 
CALCULATE(
    \[% On-Time (OTD)],
    ALL('`workspace` `supply\_silver` `envios\_limpios`')
)
```

* **Format:** Percentage (`%`, 1 decimal)
* **Business Purpose:** Company-wide OTD benchmark unaffected by visual/row-level filters (`ALL`).

```dax
Desviacion vs OTD Global = 
\[% On-Time (OTD)] - \[% OTD Global]
```

* **Format:** Custom Percentage (`+0.0%;-0.0%;0.0%`)
* **Business Purpose:** Variance in percentage points comparing a specific supplier or region against the global company benchmark.

\---

### 03\. Volumen y Riesgo (Volume \& Cost Overrun Risk)

```dax
Total Ordenes = 
DISTINCTCOUNT('`workspace` `supply\_silver` `envios\_limpios`'\[id\_envio])
```

* **Format:** Whole number with thousand separator (`,`)
* **Business Purpose:** Total count of unique shipment orders.

```dax
Ordenes con Sobrecosto = 
CALCULATE(
    \[Total Ordenes],
    '`workspace` `supply\_silver` `envios\_limpios`'\[ppv\_monto] > 0
)
```

* **Format:** Whole number with thousand separator (`,`)
* **Business Purpose:** Number of orders that experienced an unfavorable price variance (`ppv\_monto > 0`).

```dax
% Ordenes con Sobrecosto = 
DIVIDE(\[Ordenes con Sobrecosto], \[Total Ordenes], 0)
```

* **Format:** Percentage (`%`, 1 decimal)
* **Business Purpose:** Proportion of total orders affected by supplier cost overruns.

\---

### 04\. Rankings

```dax
Ranking Sobrecosto Proveedor = 
IF(
    ISINSCOPE('`workspace` `supply\_silver` `envios\_limpios`'\[proveedor]),
    RANKX(
        ALL('`workspace` `supply\_silver` `envios\_limpios`'\[proveedor]),
        \[PPV Total ($)],
        ,
        DESC,
        DENSE
    )
)
```

* **Format:** Whole number (`0` decimals)
* **Business Purpose:** Dynamically ranks suppliers (`1` = highest unfavorable PPV) within the active filter context while hiding blank rankings on matrix total rows (`ISINSCOPE`).

\---

## 🔄 How to Refresh with Your Databricks Workspace

1. Open `supply\_chain\_control\_tower.pbix` in **Power BI Desktop**.
2. Go to **Home → Transform data → Data source settings**.
3. Update the **Server Hostname** and **HTTP Path** to match your Databricks SQL Warehouse or Interactive Cluster.
4. Click **Refresh** and authenticate via Azure Active Directory (Entra ID) or a Personal Access Token (PAT).

