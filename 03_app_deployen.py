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
# MAGIC **Authentifizierung: On-Behalf-Of-User.** Die App greift mit dem Token des aufrufenden Nutzers auf Daten zu
# MAGIC (User Authorization mit den Scopes `sql` und `files`). Jeder Nutzer sieht also nur, was er laut Unity Catalog sehen darf,
# MAGIC inkl. Row Filter und Column Masks. Wer die App aufruft, braucht deshalb selbst:
# MAGIC `CAN USE` auf dem SQL Warehouse, `USE CATALOG` / `USE SCHEMA`, `SELECT` auf `dokumente_parsed` und `READ VOLUME` auf `dokumente`.
# MAGIC Beim ersten Öffnen im Browser fragt Databricks einmalig nach der Zustimmung zu den Scopes.
# MAGIC
# MAGIC Der Service Principal der App bekommt **keine Datenrechte**, nur `CAN USE` auf dem SQL Warehouse (App-Ressource).
# MAGIC Welche Tabelle die App liest, steht in `app.yaml` (`PARSED_TABLE`); dieses Notebook setzt Catalog und Schema aus den Widgets ein.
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
]
app_def = App(name=APP_NAME, description="KI Data Hub Demo: REST-API /api/<ordnungsbegriff>/<docid>[/document_rendered]",
              resources=resources,
              user_api_scopes=["sql", "files"])  # On-Behalf-Of-User: SQL Warehouse + Files API mit dem Nutzer-Token

# COMMAND ----------

# App anlegen (startet die App-Compute, dauert 2–4 Minuten) oder Ressourcen aktualisieren
try:
    w.apps.get(APP_NAME)
    print(f"App '{APP_NAME}' vorhanden, aktualisiere Ressourcen und Scopes ...")
    w.apps.update(name=APP_NAME, app=app_def)
except NotFound:
    print(f"Lege App '{APP_NAME}' an ...")
    w.apps.create_and_wait(app=app_def)

app = w.apps.get(APP_NAME)
if app.compute_status and app.compute_status.state and app.compute_status.state.value != "ACTIVE":
    print("Starte App-Compute ...")
    w.apps.start_and_wait(APP_NAME)
    app = w.apps.get(APP_NAME)

print(f"User Authorization (Scopes): {getattr(app, 'effective_user_api_scopes', None) or app.user_api_scopes}")

# Der Service Principal der App braucht keine Datenrechte (Daten laufen über das Nutzer-Token).
# Falls aus einer älteren Version noch vorhanden: wieder entziehen.
for stmt in [f"REVOKE SELECT ON TABLE {CATALOG}.{SCHEMA}.dokumente_parsed FROM `{app.service_principal_client_id}`",
             f"REVOKE READ VOLUME ON VOLUME {CATALOG}.{SCHEMA}.dokumente FROM `{app.service_principal_client_id}`"]:
    try:
        spark.sql(stmt)
    except Exception:
        pass

# COMMAND ----------

# Quellcode aus dem Repo-Ordner app/ deployen. Damit der Git-Ordner unverändert bleibt, wird app/ in einen
# Deploy-Ordner im eigenen Home kopiert und dort in app.yaml die Tabelle für Catalog/Schema eingesetzt.
import shutil

repo_app = os.path.join(os.getcwd(), "app")  # das Arbeitsverzeichnis ist der Ordner dieses Notebooks
source = f"/Workspace/Users/{w.current_user.me().user_name}/.app_deployments/{APP_NAME}"
shutil.rmtree(source, ignore_errors=True)
shutil.copytree(repo_app, source)
yaml_path = os.path.join(source, "app.yaml")
with open(yaml_path) as f:
    yaml = f.read().replace("workspace.versicherung.dokumente_parsed", f"{CATALOG}.{SCHEMA}.dokumente_parsed")
with open(yaml_path, "w") as f:
    f.write(yaml)
print(f"Deploye {source} (PARSED_TABLE = {CATALOG}.{SCHEMA}.dokumente_parsed) ...")
import time
from databricks.sdk.errors import InvalidParameterValue

# Frisch kopierte Dateien sieht die Apps-API erst nach kurzer Verzögerung: bei "Path does not exist" erneut versuchen
for versuch in range(12):
    try:
        deployment = w.apps.deploy_and_wait(app_name=APP_NAME, app_deployment=AppDeployment(source_code_path=source))
        break
    except InvalidParameterValue as e:
        if "does not exist" not in str(e) or versuch == 11:
            raise
        print("Quellordner noch nicht sichtbar, neuer Versuch in 10 s ...")
        time.sleep(10)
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
