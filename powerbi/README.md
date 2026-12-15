## 📊 Executive Dashboard (Power BI)

The Gold/Silver Delta tables are connected to **Power BI Desktop** using a Star Schema (`envios_limpios` + `dim_tarifas_proveedores_scd2`) with custom **DAX measures** (`RANKX`, `CALCULATE`, `ALL`) to monitor Purchase Price Variance (**PPV**) and On-Time Delivery (**OTD**).

![Supply Chain Control Tower](powerbi/supply_chain_dashboard.png)

* **Source File:** [`powerbi/supply_chain_control_tower.pbix`](powerbi/supply_chain_control_tower.pbix)
