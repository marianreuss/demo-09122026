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
| `03_app_deployen` | Legt die App mit ihren Ressourcen und den User-Authorization-Scopes `sql` + `files` an und deployt den Code aus `app/` |

Nach dem Setup kann man jedes Notebook einzeln öffnen und Zelle für Zelle durchgehen. Alle Notebooks lassen sich erneut ausführen.

## Die Web-App: Dokumente-REST-API

Eine kleine REST-API in Python/[FastAPI](https://fastapi.tiangolo.com/) (`app/app.py`, ~100 Zeilen), die als
[Databricks App](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/) läuft. Sie liefert zu jedem Dokument
das Ergebnis von `ai_parse_document` als JSON und auf Wunsch das Original-PDF.
Sie nutzt **On-Behalf-Of-User-Authentifizierung**: Jede Abfrage läuft mit den Rechten des aufrufenden Nutzers.

### So funktioniert sie

```mermaid
flowchart LR
    subgraph Clients
        B["Browser<br/>(Databricks-Login)"]
        C["curl / Programme<br/>(Bearer-Token)"]
    end

    subgraph WS["Databricks Workspace"]
        P["Databricks Apps<br/>Login + Token-Weitergabe"]
        subgraph APP["App ki-data-hub-dokumente-api"]
            F["FastAPI<br/>app/app.py"]
        end
        WH[("SQL Warehouse<br/>Serverless Starter")]
        subgraph UC["Unity Catalog · workspace.versicherung"]
            T[["Tabelle dokumente_parsed<br/>Metadaten + Parse-Ergebnis"]]
            V[["Volume dokumente<br/>Original-PDFs"]]
        end
    end

    subgraph SETUP["Setup (einmalig)"]
        N2["02_dokumente_ai_search<br/>ai_parse_document"]
        N3["03_app_deployen"]
    end

    B --> P
    C --> P
    P -->|"Anfrage + Nutzer-Token<br/>X-Forwarded-Access-Token"| F
    F -->|"SQL als Nutzer: Liste + JSON<br/>(Statement Execution API)"| WH
    WH -->|"UC-Rechte des Nutzers"| T
    F -->|"PDF lesen als Nutzer<br/>(Files API)"| V
    N2 -.->|"PDFs kopieren"| V
    N2 -.->|"parsen"| T
    N3 -.->|"anlegen, Scopes sql + files,<br/>deployen"| APP
```

- **Anmeldung:** Databricks Apps lässt nur angemeldete Nutzer des Workspace durch, im Browser per Login,
  aus Programmen per Databricks-OAuth-Token. Die App selbst enthält keinen Login-Code.
- **On-Behalf-Of-User:** Databricks Apps reicht das Token des Nutzers im Header `X-Forwarded-Access-Token` an die App weiter
  ([User Authorization](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/auth#user-authorization)).
  Die App baut daraus pro Anfrage einen `WorkspaceClient`, SQL-Abfragen und PDF-Download laufen also **als dieser Nutzer**:
  Unity-Catalog-Rechte, Row Filter und Column Masks greifen, und im Query History / Audit Log steht der Nutzer, nicht die App.
  Das Token ist auf die Scopes `sql` und `files` beschränkt, die `03_app_deployen` für die App setzt.
  Beim ersten Öffnen im Browser fragt Databricks einmalig nach der Zustimmung.
- **Keine Datenrechte für die App:** Der Service Principal der App hat nur `CAN USE` auf dem SQL Warehouse (App-Ressource),
  aber keinerlei Rechte auf Tabelle oder Volume. Ohne Nutzer-Token kommt die App also an keine Daten.
  Welche Tabelle sie liest, steht in `app.yaml` (`PARSED_TABLE`, setzt `03_app_deployen` aus den Widgets ein);
  die PDF-Pfade im Volume stehen in der Tabelle.
- **Kein eigener Speicher:** Die App hält keine Daten vor, jede Anfrage liest den aktuellen Stand aus Unity Catalog.
  Neue PDFs im Volume erscheinen nach einem erneuten Lauf von `02_dokumente_ai_search`.
- **Adressierung:** `ordnungsbegriff` ist der Dokumenttyp als URL-tauglicher Slug (`Konzerngeschäftsbericht` → `konzerngeschaeftsbericht`),
  `docid` der Dateiname ohne `.pdf`.

Ablauf einer Anfrage:

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant P as Databricks Apps
    participant F as FastAPI (app.py)
    participant W as SQL Warehouse
    participant V as Volume dokumente

    C->>P: GET /api/{ordnungsbegriff}/{docid}<br/>Authorization: Bearer TOKEN
    P->>P: Nutzer prüfen, Token auf Scopes sql + files einschränken
    P->>F: Anfrage + X-Forwarded-Access-Token
    Note over F,V: alle weiteren Aufrufe mit dem Nutzer-Token
    F->>W: SELECT dokument_name, dokument_typ, ... FROM dokumente_parsed
    W-->>F: Dokumentliste
    F->>F: ordnungsbegriff + docid suchen (sonst 404)
    alt JSON
        F->>W: SELECT to_json(parsed) ... WHERE dokument_name = :name
        W-->>F: Parse-Ergebnis
        F-->>C: 200 application/json
    else /document_rendered
        F->>V: Datei herunterladen (Files API)
        V-->>F: PDF-Bytes
        F-->>C: 200 application/pdf
    end
```

### Routen

Alle Routen sind `GET`, liegen unter `/api` und brauchen eine Anmeldung (siehe unten).

| Route | Antwort |
|---|---|
| `/` | Weiterleitung auf `/api/docs` |
| `/api/` | Liste aller Dokumente mit Links |
| `/api/{ordnungsbegriff}/{docid}` | Ein Dokument: Metadaten und Parse-Ergebnis als JSON |
| `/api/{ordnungsbegriff}/{docid}/document_rendered` | Das Original-PDF |
| `/api/docs` | Swagger UI zum Ausprobieren |
| `/api/openapi.json` | OpenAPI-Spezifikation |

Die beiden Beispiel-Dokumente:

| `ordnungsbegriff` | `docid` | Datei |
|---|---|---|
| `kfz-verbraucherinformation` | `verbraucherinformation-rvd` | `verbraucherinformation-rvd.pdf` (10 Seiten) |
| `konzerngeschaeftsbericht` | `2014_konzern` | `2014_konzern.pdf` (5 Seiten) |

#### `GET /api/` – Dokumentliste

Liefert alle Dokumente aus `dokumente_parsed`, sortiert nach Dateiname.

```json
{
  "dokumente": [
    {
      "ordnungsbegriff": "kfz-verbraucherinformation",
      "docid": "verbraucherinformation-rvd",
      "dokument_name": "verbraucherinformation-rvd.pdf",
      "dokument_typ": "Kfz-Verbraucherinformation",
      "volume_path": "/Volumes/workspace/versicherung/dokumente/verbraucherinformation-rvd.pdf",
      "parsed_at": "2026-12-11 14:41:34.89249",
      "links": {
        "json": "/api/kfz-verbraucherinformation/verbraucherinformation-rvd",
        "pdf": "/api/kfz-verbraucherinformation/verbraucherinformation-rvd/document_rendered"
      }
    }
  ]
}
```

#### `GET /api/{ordnungsbegriff}/{docid}` – Dokument als JSON

| Parameter | Bedeutung | Beispiel |
|---|---|---|
| `ordnungsbegriff` | Dokumenttyp als Slug | `kfz-verbraucherinformation` |
| `docid` | Dateiname ohne `.pdf` | `verbraucherinformation-rvd` |

Antwort: dieselben Felder wie in der Liste plus `parsed`, die unveränderte Ausgabe von
[`ai_parse_document`](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_parse_document) (Schema-Version 2.0):

```json
{
  "ordnungsbegriff": "kfz-verbraucherinformation",
  "docid": "verbraucherinformation-rvd",
  "dokument_name": "verbraucherinformation-rvd.pdf",
  "dokument_typ": "Kfz-Verbraucherinformation",
  "volume_path": "/Volumes/workspace/versicherung/dokumente/verbraucherinformation-rvd.pdf",
  "parsed_at": "2026-12-11 14:41:34.89249",
  "links": { "json": "...", "pdf": "..." },
  "parsed": {
    "document": {
      "pages": [ { "id": 0, "image_uri": null } ],
      "elements": [
        {
          "id": 1,
          "type": "text",
          "content": "Genossenschaftliche FinanzGruppe\nVolksbanken Raiffeisenbanken",
          "bbox": [ { "coord": [1446, 137, 1845, 199], "page_id": 0 } ],
          "confidence": 0.9764,
          "description": null
        }
      ]
    },
    "error_status": null,
    "metadata": { "id": "7d86e50a-…", "version": "2.0" }
  }
}
```

In `parsed.document.elements` steht pro erkanntem Block der `type` (`text`, `title`, `section_header`, `table` als HTML,
`figure`, `page_header`, `page_footer`, …), der Inhalt, die Position auf der Seite (`bbox`) und ein `confidence`-Wert.

#### `GET /api/{ordnungsbegriff}/{docid}/document_rendered` – Original-PDF

Gleiche Parameter wie oben. Antwort: die PDF-Datei aus dem Volume, `Content-Type: application/pdf`,
`Content-Disposition: inline` (im Browser wird sie direkt angezeigt).

#### Statuscodes

| Code | Wann |
|---|---|
| `200` | Erfolg |
| `401` | Kein, ungültiges oder abgelaufenes Token (im Browser leitet Databricks stattdessen auf den Login um) |
| `403` | Dem Nutzer fehlen Rechte (Warehouse, Tabelle oder Volume), Meldung aus Unity Catalog in `detail` |
| `404` | Kombination aus `ordnungsbegriff` und `docid` gibt es nicht, z. B. `{"detail": "Kein Dokument 'bar' unter Ordnungsbegriff 'foo'"}` |
| `502` | SQL-Abfrage fehlgeschlagen (z. B. Tabelle fehlt, Warehouse nicht erreichbar) |

### Anmeldung und Aufruf

Wer die App aufruft, braucht selbst Zugriff auf die Daten (die App greift ja in seinem Namen zu):

| Objekt | Recht |
|---|---|
| App | `CAN USE` |
| SQL Warehouse | `CAN USE` |
| Catalog / Schema | `USE CATALOG` / `USE SCHEMA` |
| Tabelle `dokumente_parsed` | `SELECT` |
| Volume `dokumente` | `READ VOLUME` |

In der Free Edition seid ihr der einzige Nutzer und habt alle Rechte.

**Im Browser:** App-URL öffnen (Link am Ende von `00_setup`, oder **Compute** → **Apps**). Sie leitet auf die Swagger UI weiter,
dort lässt sich jede Route mit **Try it out** ausprobieren.

**Per curl / aus Programmen:** Die App nimmt Databricks-OAuth-Tokens als Bearer-Token an, und zwar nur auf Pfaden unter `/api/`
(andere Pfade leiten auf den Browser-Login um). Mit der [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install):

```bash
databricks auth login --host https://<euer-workspace>.cloud.databricks.com --profile FREE
TOKEN=$(databricks auth token --profile FREE | jq -r .access_token)
APP=https://ki-data-hub-dokumente-api-<id>.aws.databricksapps.com   # URL aus dem Setup-Notebook

curl -H "Authorization: Bearer $TOKEN" "$APP/api/"
curl -H "Authorization: Bearer $TOKEN" "$APP/api/kfz-verbraucherinformation/verbraucherinformation-rvd" | jq '.parsed.document.elements[0:3]'
curl -H "Authorization: Bearer $TOKEN" -o vi.pdf "$APP/api/kfz-verbraucherinformation/verbraucherinformation-rvd/document_rendered"
```

Tokens aus `databricks auth login` haben den Scope `all-apis` und decken damit die Scopes der App ab. Für Maschine-zu-Maschine-Aufrufe
geht auch ein Token eines Service Principals ([OAuth M2M](https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m)):
Die App greift dann mit dessen Rechten zu, der Service Principal braucht also `CAN USE` auf der App und die Rechte aus der Tabelle oben.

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
