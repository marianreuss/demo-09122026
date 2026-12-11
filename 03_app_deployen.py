# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Web-App deployen: Dokumente-REST-API (Python + FastAPI)
# MAGIC
# MAGIC Legt die Databricks App aus dem Repo-Ordner `app/` an und deployt sie:
# MAGIC
# MAGIC | Route | Ergebnis |
# MAGIC |---|---|
# MAGIC | `GET /api/` | Liste der Dokumente mit Links |
# MAGIC | `GET /api/<ordnungsbegriff>/<docid>` | Dokument als JSON (Metadaten + `ai_parse_document`-Ausgabe) |
# MAGIC | `GET /api/<ordnungsbegriff>/<docid>/document_rendered` | Original-PDF aus dem Volume |
# MAGIC | `GET /api/docs` | Swagger UI zum Ausprobieren |
# MAGIC
# MAGIC Die App bekommt zwei Ressourcen: das SQL Warehouse (`CAN_USE`) und das Volume mit den PDFs (`READ VOLUME`).
# MAGIC Lesezugriff auf die Tabelle `dokumente_parsed` erhält ihr Service Principal per `GRANT`.
# MAGIC Voraussetzung: `02_dokumente_ai_search` ist gelaufen.

# COMMAND ----------

# MAGIC %pip install --quiet --upgrade databricks-sdk
# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("schema", "versicherung", "Schema")
dbutils.widgets.text("app_name", "ki-data-hub-dokumente-api", "App-Name")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")
APP_NAME = dbutils.widgets.get("app_name")

# COMMAND ----------

import json
import os

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service.apps import (
    App,
    AppDeployment,
    AppResource,
    AppResourceSqlWarehouse,
    AppResourceSqlWarehouseSqlWarehousePermission,
    AppResourceUcSecurable,
    AppResourceUcSecurableUcSecurablePermission,
    AppResourceUcSecurableUcSecurableType,
)

w = WorkspaceClient()

# SQL Warehouse: in der Free Edition gibt es genau eins ("Serverless Starter Warehouse")
warehouse = next(iter(w.warehouses.list()))
print(f"SQL Warehouse: {warehouse.name} ({warehouse.id})")

resources = [
    AppResource(
        name="sql-warehouse",
        sql_warehouse=AppResourceSqlWarehouse(
            id=warehouse.id, permission=AppResourceSqlWarehouseSqlWarehousePermission.CAN_USE),
    ),
    AppResource(
        name="dokumente-volume",
        uc_securable=AppResourceUcSecurable(
            securable_full_name=f"{CATALOG}.{SCHEMA}.dokumente",
            securable_type=AppResourceUcSecurableUcSecurableType.VOLUME,
            permission=AppResourceUcSecurableUcSecurablePermission.READ_VOLUME),
    ),
]
app_def = App(name=APP_NAME, description="KI Data Hub Demo: REST-API /api/<ordnungsbegriff>/<docid>[/document_rendered]",
              resources=resources)

# COMMAND ----------

# App anlegen (startet die App-Compute, dauert 2–4 Minuten) oder Ressourcen aktualisieren
try:
    w.apps.get(APP_NAME)
    print(f"App '{APP_NAME}' vorhanden, aktualisiere Ressourcen ...")
    w.apps.update(name=APP_NAME, app=app_def)
except NotFound:
    print(f"Lege App '{APP_NAME}' an ...")
    w.apps.create_and_wait(app=app_def)

app = w.apps.get(APP_NAME)
if app.compute_status and app.compute_status.state and app.compute_status.state.value != "ACTIVE":
    print("Starte App-Compute ...")
    w.apps.start_and_wait(APP_NAME)
    app = w.apps.get(APP_NAME)

# Service Principal der App darf die geparsten Dokumente lesen
sp = app.service_principal_client_id
for stmt in [
    f"GRANT USE CATALOG ON CATALOG {CATALOG} TO `{sp}`",
    f"GRANT USE SCHEMA ON SCHEMA {CATALOG}.{SCHEMA} TO `{sp}`",
    f"GRANT SELECT ON TABLE {CATALOG}.{SCHEMA}.dokumente_parsed TO `{sp}`",
]:
    spark.sql(stmt)
print(f"Rechte für Service Principal {sp} gesetzt.")

# COMMAND ----------

# Quellcode aus dem Repo-Ordner app/ deployen (das Arbeitsverzeichnis ist der Ordner dieses Notebooks)
source = os.path.join(os.getcwd(), "app")
print(f"Deploye {source} ...")
deployment = w.apps.deploy_and_wait(app_name=APP_NAME, app_deployment=AppDeployment(source_code_path=source))
print(f"Deployment: {deployment.status.state.value} – {deployment.status.message}")

app = w.apps.get(APP_NAME)
displayHTML(f"""
<p>App <b>{APP_NAME}</b> läuft: <a href="{app.url}" target="_blank">{app.url}</a></p>
<ul>
  <li><a href="{app.url}/api/docs" target="_blank">{app.url}/api/docs</a> – Swagger UI</li>
  <li><a href="{app.url}/api/" target="_blank">{app.url}/api/</a> – Liste der Dokumente</li>
</ul>
""")

# COMMAND ----------

dbutils.notebook.exit(json.dumps({"app": APP_NAME, "url": app.url, "deployment": deployment.status.state.value}))
