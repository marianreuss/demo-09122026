# Databricks notebook source
# MAGIC %md
# MAGIC # KI Data Hub Demo · Setup
# MAGIC
# MAGIC Richtet die komplette Demo in diesem Workspace ein (läuft auch in der **Databricks Free Edition**):
# MAGIC
# MAGIC | Schritt | Notebook | Ergebnis | Dauer (ca.) |
# MAGIC |---|---|---|---|
# MAGIC | 1 | `01_beispieldaten` | Tabellen `kunden`, `policen`, `schaeden` + View `schadenquote_uebersicht` | 1–2 min |
# MAGIC | 2 | `02_dokumente_ai_search` | PDFs im Volume `dokumente`, geparst (`dokumente_parsed`), gechunkt (`dokument_chunks`), AI-Search-Index | 10–20 min |
# MAGIC | 3 | `03_app_deployen` | Databricks App mit der Dokumente-REST-API | 5–8 min |
# MAGIC
# MAGIC **Ausführen:** oben rechts mit Serverless verbinden und *Run all* klicken. Catalog und Schema lassen sich über die Widgets anpassen
# MAGIC (Default: `workspace.versicherung`). Jedes Notebook kann man danach auch einzeln öffnen und Schritt für Schritt durchgehen.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("schema", "versicherung", "Schema")
dbutils.widgets.text("app_name", "ki-data-hub-dokumente-api", "App-Name")
params = {k: dbutils.widgets.get(k) for k in ("catalog", "schema", "app_name")}
print(params)

# COMMAND ----------

import json
import time


def schritt(notebook: str, timeout_min: int) -> dict:
    start = time.time()
    print(f"▶ {notebook} ...")
    result = dbutils.notebook.run(f"./{notebook}", timeout_min * 60, params)
    print(f"✔ {notebook} fertig nach {round((time.time() - start) / 60, 1)} min")
    return json.loads(result) if result else {}

# COMMAND ----------

daten = schritt("01_beispieldaten", 15)
print(daten)

# COMMAND ----------

dokumente = schritt("02_dokumente_ai_search", 45)
print(json.dumps(dokumente, indent=2, ensure_ascii=False))

# COMMAND ----------

app = schritt("03_app_deployen", 20)
displayHTML(f"""
<h3>Fertig</h3>
<ul>
  <li>Daten: <code>{params['catalog']}.{params['schema']}</code> – {daten}</li>
  <li>AI-Search-Index: <code>{dokumente.get('index')}</code> mit {dokumente.get('chunks')} Chunks</li>
  <li>App: <a href="{app['url']}/api/docs" target="_blank">{app['url']}/api/docs</a></li>
</ul>
""")
