"""KI Data Hub Demo: REST-API für Dokumente (Python + FastAPI).

GET /api/                                              -> Liste der Dokumente mit Links
GET /api/{ordnungsbegriff}/{docid}                     -> Dokument als JSON (Metadaten + Ausgabe von ai_parse_document)
GET /api/{ordnungsbegriff}/{docid}/document_rendered   -> Original-PDF aus dem Unity-Catalog-Volume
GET /api/docs                                          -> Swagger UI

Die Routen liegen unter /api, weil Databricks Apps Bearer-Tokens (OAuth) nur auf /api/-Pfaden annehmen;
andere Pfade leiten auf den Browser-Login um.

Daten: <catalog>.<schema>.dokumente_parsed (über das SQL Warehouse) und das Volume <catalog>.<schema>.dokumente.
Beides kommt als App-Ressource herein (app.yaml); die App meldet sich mit ihrem eigenen Service Principal an.
"""
import json
import os
import re
import time
import unicodedata

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementParameterListItem, StatementState
from fastapi import APIRouter, FastAPI, HTTPException
from fastapi.responses import RedirectResponse, Response

WAREHOUSE_ID = os.environ["DATABRICKS_WAREHOUSE_ID"]
# Die Volume-Ressource kommt als Pfad (/Volumes/<catalog>/<schema>/dokumente) oder als Name (<catalog>.<schema>.dokumente)
_vol = os.environ["DOKUMENTE_VOLUME"]
CATALOG, SCHEMA = (_vol.strip("/").split("/")[1:3] if _vol.startswith("/") else _vol.split(".")[:2])
TABLE = f"{CATALOG}.{SCHEMA}.dokumente_parsed"

w = WorkspaceClient()
app = FastAPI(title="KI Data Hub · Dokumente-API", version="1.0", docs_url="/api/docs", openapi_url="/api/openapi.json")
api = APIRouter(prefix="/api")


def slug(text: str) -> str:
    """'Konzerngeschäftsbericht' -> 'konzerngeschaeftsbericht'"""
    t = text.lower().replace("ä", "ae").replace("ö", "oe").replace("ü", "ue").replace("ß", "ss")
    t = unicodedata.normalize("NFKD", t).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]+", "-", t).strip("-")


def sql(statement: str, params: dict | None = None) -> list[list]:
    res = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE_ID, statement=statement, wait_timeout="30s",
        parameters=[StatementParameterListItem(name=k, value=v) for k, v in (params or {}).items()])
    while res.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(1)
        res = w.statement_execution.get_statement(res.statement_id)
    if res.status.state != StatementState.SUCCEEDED:
        raise HTTPException(502, f"SQL fehlgeschlagen: {res.status.error.message if res.status.error else res.status.state}")
    return (res.result.data_array if res.result else None) or []


def catalog() -> list[dict]:
    rows = sql(f"SELECT dokument_name, dokument_typ, source_path, CAST(parsed_at AS STRING) FROM {TABLE} ORDER BY dokument_name")
    out = []
    for name, typ, path, parsed_at in rows:
        docid = re.sub(r"\.pdf$", "", name, flags=re.I)
        ob = slug(typ)
        out.append({"ordnungsbegriff": ob, "docid": docid, "dokument_name": name, "dokument_typ": typ,
                    "volume_path": path.removeprefix("dbfs:"), "parsed_at": parsed_at,
                    "links": {"json": f"/api/{ob}/{docid}", "pdf": f"/api/{ob}/{docid}/document_rendered"}})
    return out


def lookup(ordnungsbegriff: str, docid: str) -> dict:
    for d in catalog():
        if d["ordnungsbegriff"] == ordnungsbegriff and d["docid"] == docid:
            return d
    raise HTTPException(404, f"Kein Dokument '{docid}' unter Ordnungsbegriff '{ordnungsbegriff}'")


@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse("/api/docs")


@api.get("/")
def list_documents():
    return {"dokumente": catalog()}


@api.get("/{ordnungsbegriff}/{docid}")
def get_document(ordnungsbegriff: str, docid: str):
    d = lookup(ordnungsbegriff, docid)
    rows = sql(f"SELECT to_json(parsed) FROM {TABLE} WHERE dokument_name = :name", {"name": d["dokument_name"]})
    parsed = json.loads(rows[0][0]) if rows and rows[0][0] else None
    return {**d, "parsed": parsed}


@api.get("/{ordnungsbegriff}/{docid}/document_rendered")
def get_pdf(ordnungsbegriff: str, docid: str):
    d = lookup(ordnungsbegriff, docid)
    data = w.files.download(d["volume_path"]).contents.read()
    return Response(content=data, media_type="application/pdf",
                    headers={"Content-Disposition": f'inline; filename="{d["dokument_name"]}"'})


app.include_router(api)
