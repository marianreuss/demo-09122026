# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Dokumente: Parsing, Chunking, Embedding & AI Search
# MAGIC
# MAGIC End-to-End von PDF-Dokumenten bis zur semantischen Suche:
# MAGIC
# MAGIC 1. **Dokumente ins Volume** – die PDFs aus dem Repo-Ordner `dokumente/` landen im Unity-Catalog-Volume `<catalog>.<schema>.dokumente`
# MAGIC 2. **Parsen (`ai_parse_document`)** – Seiten, Überschriften, Text und Tabellen als strukturiertes JSON (`VARIANT`)
# MAGIC 3. **Chunking (`ai_prep_search`)** – RAG-fertige Chunks (`chunk_to_embed` / `chunk_to_retrieve`) in einer Delta-Tabelle
# MAGIC 4. **Embedding & Index (AI Search)** – Delta Sync Index mit Managed Embeddings
# MAGIC 5. **Abfragen** – semantisch (ANN), hybrid, mit Metadaten-Filter und per SQL `vector_search()`
# MAGIC
# MAGIC Läuft komplett auf Serverless (auch in der Free Edition: dort ist genau ein AI-Search-Endpoint erlaubt).

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("schema", "versicherung", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

VOLUME = f"{CATALOG}.{SCHEMA}.dokumente"
VOLUME_PATH = f"/Volumes/{CATALOG}/{SCHEMA}/dokumente"
PARSED_TABLE = f"{CATALOG}.{SCHEMA}.dokumente_parsed"
CHUNKS_TABLE = f"{CATALOG}.{SCHEMA}.dokument_chunks"
VS_ENDPOINT = "ki_data_hub_demo"
VS_INDEX = f"{CATALOG}.{SCHEMA}.dokument_chunks_index"
EMBEDDING_MODEL = "databricks-qwen3-embedding-0-6b"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Dokumente aus dem Repo ins Volume kopieren

# COMMAND ----------

import os
import shutil

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {VOLUME} COMMENT 'Beispiel-PDFs für die Dokumenten-Demo'")

# Das Arbeitsverzeichnis eines Notebooks ist sein Ordner im Workspace, also der geklonte Git-Ordner
quelle = os.path.join(os.getcwd(), "dokumente")
for datei in sorted(os.listdir(quelle)):
    if datei.lower().endswith(".pdf"):
        shutil.copy(os.path.join(quelle, datei), os.path.join(VOLUME_PATH, datei))
        print("kopiert:", datei)

display(spark.sql(f"LIST '{VOLUME_PATH}'"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Dokumente parsen mit `ai_parse_document`

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {PARSED_TABLE} AS
SELECT
  path AS source_path,
  regexp_extract(path, '[^/]+$', 0) AS dokument_name,
  CASE
    WHEN lower(path) LIKE '%verbraucherinformation%' THEN 'Kfz-Verbraucherinformation'
    WHEN lower(path) LIKE '%konzern%' THEN 'Konzerngeschäftsbericht'
    ELSE 'Sonstiges'
  END AS dokument_typ,
  ai_parse_document(content, map('version', '2.0')) AS parsed,
  current_timestamp() AS parsed_at
FROM read_files('{VOLUME_PATH}/', format => 'binaryFile')
""")

display(spark.sql(f"""
SELECT
  dokument_name,
  dokument_typ,
  size(variant_get(parsed, '$.document.pages', 'ARRAY<VARIANT>')) AS seiten,
  size(variant_get(parsed, '$.document.elements', 'ARRAY<VARIANT>')) AS elemente,
  parsed,
  parsed:error_status AS parse_error
FROM {PARSED_TABLE}
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Semantisches Chunking & Kontext-Anreicherung mit `ai_prep_search`
# MAGIC
# MAGIC Wichtig für AI Search: Die Quelltabelle des Index **nicht** per `CREATE OR REPLACE` neu anlegen.
# MAGIC `REPLACE` vergibt eine neue Delta-Tabellen-ID, der Sync des Index bricht dann ab
# MAGIC (`DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE`). Daher: Staging-Tabelle neu bauen, dann `MERGE`.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {CHUNKS_TABLE}_staging AS
WITH prepped AS (
  SELECT source_path, dokument_name, dokument_typ, ai_prep_search(parsed) AS prep
  FROM {PARSED_TABLE}
  -- parsed:error_status ist ein VARIANT; JSON-null ist nicht SQL-NULL, daher erst nach STRING casten
  WHERE parsed:error_status::string IS NULL
),
exploded AS (
  SELECT source_path, dokument_name, dokument_typ,
         explode(variant_get(prep, '$.document.contents', 'ARRAY<VARIANT>')) AS chunk
  FROM prepped
)
SELECT
  variant_get(chunk, '$.chunk_id',          'STRING') AS chunk_id,
  variant_get(chunk, '$.chunk_position',    'INT')    AS chunk_position,
  dokument_name,
  dokument_typ,
  variant_get(chunk, '$.chunk_to_retrieve', 'STRING') AS chunk_to_retrieve,
  variant_get(chunk, '$.chunk_to_embed',    'STRING') AS chunk_to_embed,
  source_path,
  current_timestamp() AS prepped_at
FROM exploded
QUALIFY row_number() OVER (PARTITION BY variant_get(chunk, '$.chunk_id', 'STRING') ORDER BY source_path) = 1
""")

# Quelltabelle des Index: einmal anlegen, mit Change Data Feed für den Delta Sync
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CHUNKS_TABLE} (
  chunk_id STRING, chunk_position INT, dokument_name STRING, dokument_typ STRING,
  chunk_to_retrieve STRING, chunk_to_embed STRING, source_path STRING, prepped_at TIMESTAMP
) TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")

# Geänderte Chunks aktualisieren (werden neu eingebettet), neue einfügen, entfallene löschen
spark.sql(f"""
MERGE INTO {CHUNKS_TABLE} AS t
USING {CHUNKS_TABLE}_staging AS s
ON t.chunk_id = s.chunk_id
WHEN MATCHED AND (t.chunk_to_embed IS DISTINCT FROM s.chunk_to_embed
               OR t.chunk_to_retrieve IS DISTINCT FROM s.chunk_to_retrieve
               OR t.chunk_position IS DISTINCT FROM s.chunk_position
               OR t.dokument_typ IS DISTINCT FROM s.dokument_typ) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE
""")

display(spark.sql(f"""
SELECT chunk_id, chunk_position, dokument_name, dokument_typ, left(chunk_to_retrieve, 120) AS vorschau
FROM {CHUNKS_TABLE}
ORDER BY dokument_name, chunk_position
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Embedding & AI Search Delta Sync Index anlegen / synchronisieren
# MAGIC
# MAGIC Beim ersten Lauf dauert das Anlegen des Endpoints einige Minuten.

# COMMAND ----------

import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import BadRequest, NotFound
from databricks.sdk.service.vectorsearch import (
    DeltaSyncVectorIndexSpecRequest,
    EmbeddingSourceColumn,
    EndpointType,
    PipelineType,
    VectorIndexType,
)

w = WorkspaceClient()

# 4a. Endpoint sicherstellen (Free Edition: maximal ein Endpoint, ggf. den vorhandenen nutzen)
vorhandene = [e.name for e in w.vector_search_endpoints.list_endpoints()]
if VS_ENDPOINT not in vorhandene:
    if vorhandene:
        VS_ENDPOINT = vorhandene[0]
        print(f"Nutze vorhandenen AI-Search-Endpoint '{VS_ENDPOINT}'")
    else:
        print(f"Erstelle AI-Search-Endpoint '{VS_ENDPOINT}' ...")
        w.vector_search_endpoints.create_endpoint(name=VS_ENDPOINT, endpoint_type=EndpointType.STANDARD)

while True:
    ep = w.vector_search_endpoints.get_endpoint(VS_ENDPOINT)
    state = ep.endpoint_status.state.value if ep.endpoint_status and ep.endpoint_status.state else "UNKNOWN"
    if state == "ONLINE":
        print(f"Endpoint '{VS_ENDPOINT}' ist ONLINE.")
        break
    print(f"Warte auf Endpoint '{VS_ENDPOINT}' (Status: {state}) ...")
    time.sleep(20)

# 4b. Delta Sync Index mit Managed Embeddings (Spalte chunk_to_embed) anlegen oder synchronisieren
try:
    w.vector_search_indexes.get_index(VS_INDEX)
    print(f"Index vorhanden: {VS_INDEX} – starte Sync ...")
    # Sync geht nur, wenn die Index-Pipeline nicht gerade initialisiert oder läuft
    for versuch in range(40):
        try:
            w.vector_search_indexes.sync_index(VS_INDEX)
            break
        except BadRequest as e:
            if "not ready to sync" not in str(e):
                raise
            print("Index-Pipeline noch beschäftigt, neuer Versuch in 15 s ...")
            time.sleep(15)
    else:
        raise TimeoutError(f"Sync für {VS_INDEX} konnte nicht gestartet werden.")
except NotFound:
    print(f"Erstelle Delta Sync Index '{VS_INDEX}' mit Embedding-Modell '{EMBEDDING_MODEL}' ...")
    w.vector_search_indexes.create_index(
        name=VS_INDEX,
        endpoint_name=VS_ENDPOINT,
        primary_key="chunk_id",
        index_type=VectorIndexType.DELTA_SYNC,
        delta_sync_index_spec=DeltaSyncVectorIndexSpecRequest(
            source_table=CHUNKS_TABLE,
            pipeline_type=PipelineType.TRIGGERED,
            embedding_source_columns=[
                EmbeddingSourceColumn(name="chunk_to_embed", embedding_model_endpoint_name=EMBEDDING_MODEL)
            ],
        ),
    )

# Warten, bis der Index bereit ist und alle Chunks enthält
erwartet = spark.table(CHUNKS_TABLE).count()
deadline = time.time() + 1800
while time.time() < deadline:
    status = w.vector_search_indexes.get_index(VS_INDEX).status
    ready = bool(status and status.ready)
    rows = status.indexed_row_count if status else None
    print(f"Index-Status: ready={ready}, indizierte Zeilen={rows}/{erwartet}")
    if ready and rows == erwartet:
        break
    time.sleep(20)
else:
    raise TimeoutError(f"Index {VS_INDEX} wurde nicht rechtzeitig fertig.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5a. Index per Python SDK abfragen (semantisch, hybrid, gefiltert)

# COMMAND ----------

import json

queries = [
    {
        "label": "Semantische Suche (ANN)",
        "query_text": "Wer sind die Anteilseigner der R+V Versicherung und wie groß ist das Filialnetz der Volksbanken und Raiffeisenbanken?",
        "query_type": "ANN",
        "filters_json": None,
    },
    {
        "label": "Hybrid Search (Semantik + Keyword)",
        "query_text": "Welche Leistungen umfasst die Kfz-Haftpflichtversicherung und wer ist versichert?",
        "query_type": "HYBRID",
        "filters_json": None,
    },
    {
        "label": "Gefilterte Suche (dokument_typ = Kfz-Verbraucherinformation)",
        "query_text": "An wen kann ich mich bei Fragen oder Beschwerden wenden?",
        "query_type": "HYBRID",
        "filters_json": json.dumps({"dokument_typ": "Kfz-Verbraucherinformation"}),
    },
]

query_summary = []
for q in queries:
    kwargs = dict(
        index_name=VS_INDEX,
        columns=["chunk_id", "dokument_name", "dokument_typ", "chunk_to_retrieve"],
        query_text=q["query_text"],
        query_type=q["query_type"],
        num_results=2,
    )
    if q["filters_json"]:
        kwargs["filters_json"] = q["filters_json"]
    res = w.vector_search_indexes.query_index(**kwargs)
    print(f"\n=== {q['label']} ===\nFrage: {q['query_text']}")
    hits = []
    for chunk_id, dok, typ, text, score in res.result.data_array or []:
        preview = (text or "")[:180].replace("\n", " ")
        print(f"  [{score:.4f}] {dok} ({typ}) -> {preview}...")
        hits.append({"dok": dok, "score": round(float(score), 4)})
    query_summary.append({"label": q["label"], "hits": hits})

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5b. Index direkt per SQL abfragen (`vector_search()`)

# COMMAND ----------

display(spark.sql(f"""
SELECT dokument_name, dokument_typ, round(search_score, 4) AS score, chunk_to_retrieve
FROM vector_search(
  index => '{VS_INDEX}',
  query_text => 'Welche Rolle spielt die DZ BANK Gruppe für die R+V Versicherung?',
  num_results => 2
)
"""))

# COMMAND ----------

dbutils.notebook.exit(json.dumps({
    "parsed_docs": spark.table(PARSED_TABLE).count(),
    "chunks": spark.table(CHUNKS_TABLE).count(),
    "index": VS_INDEX,
    "queries": query_summary,
}, ensure_ascii=False))
