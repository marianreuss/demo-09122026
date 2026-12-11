# KI Data Hub Demo – zum Selbst-Ausprobieren in der Databricks Free Edition

Die Demo aus dem Workshop vom 09.12.2026 zum Nachbauen, komplett in einem eigenen Workspace der
[Databricks Free Edition](https://www.databricks.com/learn/free-edition) (kostenlos, nur Serverless):

1. **Beispieldaten** – synthetisches Versicherungs-Dataset: Kunden, Policen, Schäden und eine Kennzahlen-View
2. **Dokumente** – zwei PDFs (liegen im Repo unter `dokumente/`) werden mit `ai_parse_document` geparst,
   mit `ai_prep_search` gechunkt, mit Managed Embeddings in einen **AI-Search-Index** geschrieben und abgefragt
3. **Web-App** – eine kleine REST-API in Python/FastAPI als Databricks App:
   `/api/<ordnungsbegriff>/<docid>` liefert das geparste Dokument als JSON, `/api/<ordnungsbegriff>/<docid>/document_rendered` das PDF

Kein Bundle, keine CLI nötig: Repo als Git-Ordner klonen, ein Setup-Notebook ausführen.

## Einrichten

1. Free-Edition-Workspace anlegen (falls noch nicht vorhanden): [Sign up](https://www.databricks.com/learn/free-edition)
2. Im Workspace links auf **Workspace** → **Create** → **Git folder**, als URL dieses Repo eintragen und **Create Git folder** klicken
3. Im neuen Ordner das Notebook **`00_setup`** öffnen, oben rechts **Serverless** als Compute wählen und **Run all** klicken

Das Setup dauert beim ersten Mal etwa 20–30 Minuten (der AI-Search-Endpoint und die App-Compute brauchen ein paar Minuten zum Starten).
Am Ende zeigt das Notebook den Link zur App.

Catalog und Schema lassen sich oben im Notebook über die Widgets ändern (Default `workspace.versicherung`).

## Was angelegt wird

| Objekt | Name (Default) |
|---|---|
| Tabellen | `workspace.versicherung.kunden`, `policen`, `schaeden` |
| View | `workspace.versicherung.schadenquote_uebersicht` |
| Volume mit den PDFs | `workspace.versicherung.dokumente` |
| Geparste Dokumente | `workspace.versicherung.dokumente_parsed` (Spalte `parsed` = Ausgabe von `ai_parse_document`) |
| Chunks | `workspace.versicherung.dokument_chunks` |
| AI-Search-Endpoint / Index | `ki_data_hub_demo` / `workspace.versicherung.dokument_chunks_index` |
| Databricks App | `ki-data-hub-dokumente-api` |

## Die Notebooks

| Notebook | Inhalt |
|---|---|
| `00_setup` | Führt die drei folgenden Notebooks nacheinander aus |
| `01_beispieldaten` | Erzeugt die Beispieldaten (fester Seed, bei jedem Lauf identisch) |
| `02_dokumente_ai_search` | Volume → `ai_parse_document` → `ai_prep_search` → AI-Search-Index → Abfragen (Python SDK und SQL `vector_search()`) |
| `03_app_deployen` | Legt die App mit ihren Ressourcen an, vergibt die Leserechte und deployt den Code aus `app/` |

Nach dem Setup kann man jedes Notebook einzeln öffnen und Zelle für Zelle durchgehen. Alle Notebooks lassen sich erneut ausführen.

## Die App abfragen

| Route | Ergebnis |
|---|---|
| `GET /api/` | Liste der Dokumente mit Links |
| `GET /api/<ordnungsbegriff>/<docid>` | Dokument als JSON (Metadaten + Parse-Ergebnis) |
| `GET /api/<ordnungsbegriff>/<docid>/document_rendered` | Original-PDF |
| `GET /api/docs` | Swagger UI |

Beispiele: `/api/kfz-verbraucherinformation/verbraucherinformation-rvd` und
`/api/konzerngeschaeftsbericht/2014_konzern/document_rendered`.

**Im Browser:** App-URL öffnen (leitet auf die Swagger UI weiter), dort lässt sich jede Route direkt ausprobieren.

**Per curl / aus anderen Programmen:** Die App nimmt Databricks-OAuth-Tokens als Bearer-Token an (nur auf Pfaden unter `/api/`).
Mit der [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install):

```bash
databricks auth login --host https://<euer-workspace>.cloud.databricks.com --profile FREE
TOKEN=$(databricks auth token --profile FREE | jq -r .access_token)
APP=https://ki-data-hub-dokumente-api-<id>.aws.databricksapps.com   # URL aus dem Setup-Notebook

curl -H "Authorization: Bearer $TOKEN" "$APP/api/"
curl -H "Authorization: Bearer $TOKEN" "$APP/api/kfz-verbraucherinformation/verbraucherinformation-rvd" | jq '.parsed.document.elements[0:3]'
curl -H "Authorization: Bearer $TOKEN" -o vi.pdf "$APP/api/kfz-verbraucherinformation/verbraucherinformation-rvd/document_rendered"
```

## Hinweise zur Free Edition

- Nur Serverless, ein SQL Warehouse (2X-Small), **ein** AI-Search-Endpoint und bis zu drei Apps. Existiert schon ein AI-Search-Endpoint, nutzt `02` diesen.
- Apps werden nach 24 Stunden automatisch gestoppt. Wieder starten: **Compute** → **Apps** → App öffnen → **Start**.
- Bei Überschreiten der Tages-Quotas wird die Compute bis zum nächsten Tag gestoppt; Daten bleiben erhalten.
- Free Edition ist nicht für kommerzielle Nutzung oder echte Unternehmensdaten gedacht: [Einschränkungen](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).
- Nicht enthalten ist der Cosmos-DB-Teil der Demo (Change Feed): Der Cosmos-Spark-Connector ist eine Maven-Bibliothek und braucht
  Classic Compute sowie eine Cosmos-DB-Instanz in Azure.

## Aufräumen

App löschen (**Compute** → **Apps**), AI-Search-Endpoint löschen (**Compute** → **Vector Search**), dann in einem Notebook oder im SQL Editor:

```sql
DROP SCHEMA workspace.versicherung CASCADE;
```

## Inhalt des Repos

```
00_setup.py                 Setup-Notebook (Run all)
01_beispieldaten.py         Beispieldaten
02_dokumente_ai_search.py   Parsing, Chunking, AI Search
03_app_deployen.py          App anlegen und deployen
app/                        Quellcode der App (FastAPI)
dokumente/                  Die beiden Beispiel-PDFs
```

Die Notebooks liegen im Databricks-Source-Format (`.py` mit `# Databricks notebook source`) und werden im Git-Ordner als Notebooks geöffnet.
