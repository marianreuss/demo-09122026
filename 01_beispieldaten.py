# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Beispieldaten: Kunden, Policen, Schäden
# MAGIC
# MAGIC Erzeugt ein synthetisches Versicherungs-Dataset (fester Seed, also bei jedem Lauf identisch):
# MAGIC
# MAGIC | Tabelle | Inhalt |
# MAGIC |---|---|
# MAGIC | `kunden` | 500 Versicherungsnehmer (Privat-, Firmen-, Agrarkunden) |
# MAGIC | `policen` | ~1.150 Verträge mit Sparte, Tarif, Jahresbeitrag |
# MAGIC | `schaeden` | 600 Schadenmeldungen 2024–2026 |
# MAGIC | `schadenquote_uebersicht` | View: Kennzahlen nach Sparte, Vertriebskanal und Bundesland |
# MAGIC
# MAGIC Läuft auf Serverless (auch in der Free Edition). Wird von `00_setup` aufgerufen, kann aber auch allein laufen.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("schema", "versicherung", "Schema")
CATALOG = dbutils.widgets.get("catalog")
SCHEMA = dbutils.widgets.get("schema")

# COMMAND ----------

import json
import random
from datetime import date, timedelta
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


spark.sql(
    f"""
    CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}
    COMMENT 'Synthetisches Versicherungs-Dataset (Kunden, Policen, Schäden) und Dokumente für die KI-Data-Hub-Demo'
    """
)

rng = random.Random(42)

VORNAMEN = [
    "Anna", "Lukas", "Sophie", "Maximilian", "Marie", "Jonas", "Laura", "Felix",
    "Julia", "Paul", "Hannah", "Leon", "Katharina", "Tim", "Sarah", "Niklas",
    "Lisa", "Jan", "Lena", "Tobias", "Stefan", "Petra", "Michael", "Sabine",
    "Thomas", "Claudia", "Andreas", "Martina", "Christian", "Birgit", "Markus", "Heike",
]
NACHNAMEN = [
    "Müller", "Schmidt", "Schneider", "Fischer", "Weber", "Meyer", "Wagner", "Becker",
    "Schulz", "Hoffmann", "Schäfer", "Koch", "Bauer", "Richter", "Klein", "Wolf",
    "Schröder", "Neumann", "Schwarz", "Zimmermann", "Braun", "Krüger", "Hofmann", "Hartmann",
    "Lange", "Schmitt", "Werner", "Schmitz", "Krause", "Meier", "Lehmann", "Huber",
]
ORTE = [
    ("Wiesbaden", "65183", "Hessen", "Mitte"),
    ("Frankfurt am Main", "60311", "Hessen", "Mitte"),
    ("Kassel", "34117", "Hessen", "Mitte"),
    ("Stuttgart", "70173", "Baden-Württemberg", "Süd"),
    ("Karlsruhe", "76133", "Baden-Württemberg", "Süd"),
    ("Mannheim", "68161", "Baden-Württemberg", "Süd"),
    ("München", "80331", "Bayern", "Süd"),
    ("Nürnberg", "90402", "Bayern", "Süd"),
    ("Augsburg", "86150", "Bayern", "Süd"),
    ("Köln", "50667", "Nordrhein-Westfalen", "West"),
    ("Düsseldorf", "40213", "Nordrhein-Westfalen", "West"),
    ("Münster", "48143", "Nordrhein-Westfalen", "West"),
    ("Hannover", "30159", "Niedersachsen", "Nord"),
    ("Hamburg", "20095", "Hamburg", "Nord"),
    ("Bremen", "28195", "Bremen", "Nord"),
    ("Berlin", "10117", "Berlin", "Ost"),
    ("Dresden", "01067", "Sachsen", "Ost"),
    ("Leipzig", "04109", "Sachsen", "Ost"),
    ("Mainz", "55116", "Rheinland-Pfalz", "Mitte"),
    ("Kiel", "24103", "Schleswig-Holstein", "Nord"),
]
SEGMENTE = ["Privatkunde", "Firmenkunde", "Agrar"]
SEGMENT_WEIGHTS = [0.72, 0.20, 0.08]
KANAELE = ["Volksbank Raiffeisenbank", "R+V Außendienst", "Direkt / Online", "Makler"]
KANAL_WEIGHTS = [0.54, 0.22, 0.16, 0.08]
BONITAET = ["A", "B", "C"]
BONITAET_WEIGHTS = [0.62, 0.30, 0.08]

# COMMAND ----------

# 1. Kunden (500 rows)
kunden_rows = []
for i in range(1, 501):
    ort, plz, bundesland, region = rng.choice(ORTE)
    seg = rng.choices(SEGMENTE, weights=SEGMENT_WEIGHTS, k=1)[0]
    kanal = rng.choices(KANAELE, weights=KANAL_WEIGHTS, k=1)[0]
    bon = rng.choices(BONITAET, weights=BONITAET_WEIGHTS, k=1)[0]
    geb = date(1948, 1, 1) + timedelta(days=rng.randint(0, 56 * 365))
    seit = date(2005, 1, 1) + timedelta(days=rng.randint(0, 21 * 365))
    kunden_rows.append(
        (
            f"KND-{i:05d}",
            rng.choice(VORNAMEN),
            rng.choice(NACHNAMEN),
            geb,
            seg,
            kanal,
            plz,
            ort,
            bundesland,
            region,
            seit,
            bon,
        )
    )

kunden_schema = StructType(
    [
        StructField("kunde_id", StringType(), False),
        StructField("vorname", StringType(), False),
        StructField("nachname", StringType(), False),
        StructField("geburtsdatum", DateType(), False),
        StructField("kundensegment", StringType(), False),
        StructField("vertriebskanal", StringType(), False),
        StructField("plz", StringType(), False),
        StructField("ort", StringType(), False),
        StructField("bundesland", StringType(), False),
        StructField("vr_bank_region", StringType(), False),
        StructField("kunde_seit", DateType(), False),
        StructField("bonitaetsklasse", StringType(), False),
    ]
)

df_kunden = spark.createDataFrame(kunden_rows, schema=kunden_schema)
df_kunden.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA}.kunden"
)

# COMMAND ----------

# 2. Policen (~1,200 rows)
SPARTEN_BY_SEG = {
    "Privatkunde": [
        ("Kfz", 680.0, 220.0),
        ("Wohngebäude", 540.0, 180.0),
        ("Privathaftpflicht", 95.0, 25.0),
        ("Hausrat", 165.0, 55.0),
        ("Rechtsschutz", 290.0, 80.0),
        ("Unfall", 240.0, 70.0),
    ],
    "Firmenkunde": [
        ("Betriebshaftpflicht", 2400.0, 900.0),
        ("Kfz-Flotte", 4800.0, 1600.0),
        ("Cyber-Schutz", 1850.0, 650.0),
        ("Rechtsschutz", 1150.0, 350.0),
        ("Wohngebäude", 2100.0, 750.0),
    ],
    "Agrar": [
        ("Agrar-Kombi", 3200.0, 1100.0),
        ("Kfz", 1250.0, 400.0),
        ("Wohngebäude", 1650.0, 550.0),
        ("Betriebshaftpflicht", 1900.0, 600.0),
    ],
}
TARIFE = [("Basis", 0.85), ("Komfort", 1.0), ("Komfort Plus", 1.25)]
ZAHLWEISEN = ["Jährlich", "Halbjährlich", "Monatlich"]
SB_WERTE = [0, 150, 300, 500, 1000]

policen_rows = []
pol_idx = 1
for k in kunden_rows:
    kunde_id, seg, kunde_seit = k[0], k[4], k[10]
    n_pol = rng.choices([1, 2, 3, 4], weights=[0.20, 0.40, 0.28, 0.12], k=1)[0]
    chosen_sparten = rng.sample(
        SPARTEN_BY_SEG[seg], k=min(n_pol, len(SPARTEN_BY_SEG[seg]))
    )
    for sparte, base_prem, spread in chosen_sparten:
        tarif, mult = rng.choices(TARIFE, weights=[0.28, 0.47, 0.25], k=1)[0]
        beitrag = round(max(55.0, rng.gauss(base_prem * mult, spread * 0.45)), 2)
        status = rng.choices(["Aktiv", "Gekündigt", "Ruhend"], weights=[0.84, 0.12, 0.04], k=1)[0]
        beginn = max(kunde_seit, date(2019, 1, 1) + timedelta(days=rng.randint(0, 7 * 365)))
        if beginn > date(2026, 11, 1):
            beginn = date(2026, 6, 1)
        ende = (
            beginn + timedelta(days=rng.randint(180, 1200))
            if status == "Gekündigt"
            else None
        )
        if ende and ende > date(2026, 12, 1):
            ende = date(2026, 11, 15)
        policen_rows.append(
            (
                f"POL-{pol_idx:06d}",
                kunde_id,
                sparte,
                tarif,
                status,
                beginn,
                ende,
                beitrag,
                rng.choice(SB_WERTE),
                rng.choices(ZAHLWEISEN, weights=[0.55, 0.15, 0.30], k=1)[0],
            )
        )
        pol_idx += 1

policen_schema = StructType(
    [
        StructField("police_id", StringType(), False),
        StructField("kunde_id", StringType(), False),
        StructField("sparte", StringType(), False),
        StructField("tarif", StringType(), False),
        StructField("status", StringType(), False),
        StructField("vertragsbeginn", DateType(), False),
        StructField("vertragsende", DateType(), True),
        StructField("jahresbeitrag_eur", DoubleType(), False),
        StructField("selbstbeteiligung_eur", IntegerType(), False),
        StructField("zahlweise", StringType(), False),
    ]
)

df_policen = spark.createDataFrame(policen_rows, schema=policen_schema)
df_policen.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA}.policen"
)

# COMMAND ----------

# 3. Schäden (~600 rows across 2024-2026)
URSACHEN = {
    "Kfz": [("Auffahrunfall", 3200), ("Wildunfall", 2400), ("Parkrempler", 1150), ("Hagel/Sturm", 4100), ("Glasschaden", 650)],
    "Kfz-Flotte": [("Auffahrunfall", 4800), ("Rangierschaden", 2300), ("Hagel/Sturm", 7500), ("Glasschaden", 900)],
    "Wohngebäude": [("Leitungswasser", 6200), ("Sturm/Hagel", 5400), ("Elementarschaden", 11500), ("Feuer", 18000)],
    "Privathaftpflicht": [("Sachschaden Dritte", 950), ("Mietsachschaden", 1400), ("Personenschaden", 4200)],
    "Hausrat": [("Einbruchdiebstahl", 2800), ("Leitungswasser", 2100), ("Überspannung", 1100), ("Fahrraddiebstahl", 1450)],
    "Rechtsschutz": [("Verkehrsrecht", 1600), ("Arbeitsrecht", 2900), ("Vertragsrecht", 2100), ("Mietrecht", 1800)],
    "Unfall": [("Freizeitunfall", 3500), ("Sportunfall", 2600), ("Haushaltsunfall", 1900)],
    "Betriebshaftpflicht": [("Tätigkeitsschaden", 6800), ("Produkthaftung", 12500), ("Personenschaden", 9400)],
    "Cyber-Schutz": [("Ransomware", 19000), ("Phishing / Datenverlust", 7500), ("Betriebsunterbrechung IT", 11000)],
    "Agrar-Kombi": [("Ernteschaden Hagel", 9500), ("Maschinenbruch", 6200), ("Sturm Gebäude", 8400)],
}

schaeden_rows = []
for s_idx in range(1, 601):
    pol = rng.choice(policen_rows)
    police_id, kunde_id, sparte, sb = pol[0], pol[1], pol[2], pol[8]
    ursache, mean_amt = rng.choice(URSACHEN[sparte])
    schaden_dt = date(2024, 1, 1) + timedelta(days=rng.randint(0, 1065))
    melde_dt = schaden_dt + timedelta(days=rng.randint(0, 14))
    if melde_dt > date(2026, 12, 7):
        melde_dt = date(2026, 12, 7)
        schaden_dt = melde_dt - timedelta(days=rng.randint(0, 7))
    status = rng.choices(
        ["Reguliert", "In Prüfung", "Gemeldet", "Abgelehnt"],
        weights=[0.68, 0.15, 0.08, 0.09],
        k=1,
    )[0]
    # Log-normal-like severity with realistic variance
    schadenhoehe = round(max(120.0, rng.lognormvariate(0.0, 0.55) * mean_amt), 2)
    betrug = rng.random() < 0.035
    if status == "Reguliert":
        dauer = rng.randint(3, 45)
        abschluss_dt = min(date(2026, 12, 8), melde_dt + timedelta(days=dauer))
        auszahlung = round(max(0.0, schadenhoehe - sb), 2)
    elif status == "Abgelehnt":
        dauer = rng.randint(5, 35)
        abschluss_dt = min(date(2026, 12, 8), melde_dt + timedelta(days=dauer))
        auszahlung = 0.0
    else:
        dauer = None
        abschluss_dt = None
        auszahlung = 0.0

    schaeden_rows.append(
        (
            f"SCH-{schaden_dt.year}-{s_idx:04d}",
            police_id,
            kunde_id,
            sparte,
            schaden_dt,
            melde_dt,
            abschluss_dt,
            ursache,
            status,
            schadenhoehe,
            auszahlung,
            dauer,
            betrug,
        )
    )

schaeden_schema = StructType(
    [
        StructField("schaden_id", StringType(), False),
        StructField("police_id", StringType(), False),
        StructField("kunde_id", StringType(), False),
        StructField("sparte", StringType(), False),
        StructField("schadendatum", DateType(), False),
        StructField("meldedatum", DateType(), False),
        StructField("abschlussdatum", DateType(), True),
        StructField("schadenursache", StringType(), False),
        StructField("status", StringType(), False),
        StructField("schadenhoehe_eur", DoubleType(), False),
        StructField("auszahlungsbetrag_eur", DoubleType(), False),
        StructField("bearbeitungsdauer_tage", IntegerType(), True),
        StructField("betrugsverdacht_flag", BooleanType(), False),
    ]
)

df_schaeden = spark.createDataFrame(schaeden_rows, schema=schaeden_schema)
df_schaeden.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    f"{CATALOG}.{SCHEMA}.schaeden"
)

# COMMAND ----------

# Table comments & constraints
spark.sql(f"COMMENT ON TABLE {CATALOG}.{SCHEMA}.kunden IS 'Synthetische Versicherungsnehmer (Privat-, Firmen- und Agrarkunden) mit VR-Bank-Vertriebskanal und Bundesland'")
spark.sql(f"COMMENT ON TABLE {CATALOG}.{SCHEMA}.policen IS 'Synthetische Versicherungsverträge (Kfz, Wohngebäude, Haftpflicht, Hausrat, Rechtsschutz, Agrar, Cyber) inkl. Jahresbeitrag'")
spark.sql(f"COMMENT ON TABLE {CATALOG}.{SCHEMA}.schaeden IS 'Synthetische Schadenmeldungen 2024-2026 inkl. Schadenursache, Regulierung, Auszahlung und Betrugsverdacht-Flag'")

for ddl in [
    f"ALTER TABLE {CATALOG}.{SCHEMA}.kunden ALTER COLUMN kunde_id SET NOT NULL",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.policen ALTER COLUMN police_id SET NOT NULL",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.schaeden ALTER COLUMN schaden_id SET NOT NULL",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.kunden DROP CONSTRAINT IF EXISTS pk_kunden",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.kunden ADD CONSTRAINT pk_kunden PRIMARY KEY (kunde_id)",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.policen DROP CONSTRAINT IF EXISTS pk_policen",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.policen ADD CONSTRAINT pk_policen PRIMARY KEY (police_id)",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.policen DROP CONSTRAINT IF EXISTS fk_policen_kunden",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.policen ADD CONSTRAINT fk_policen_kunden FOREIGN KEY (kunde_id) REFERENCES {CATALOG}.{SCHEMA}.kunden (kunde_id)",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.schaeden DROP CONSTRAINT IF EXISTS pk_schaeden",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.schaeden ADD CONSTRAINT pk_schaeden PRIMARY KEY (schaden_id)",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.schaeden DROP CONSTRAINT IF EXISTS fk_schaeden_policen",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.schaeden ADD CONSTRAINT fk_schaeden_policen FOREIGN KEY (police_id) REFERENCES {CATALOG}.{SCHEMA}.policen (police_id)",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.schaeden DROP CONSTRAINT IF EXISTS fk_schaeden_kunden",
    f"ALTER TABLE {CATALOG}.{SCHEMA}.schaeden ADD CONSTRAINT fk_schaeden_kunden FOREIGN KEY (kunde_id) REFERENCES {CATALOG}.{SCHEMA}.kunden (kunde_id)",
]:
    spark.sql(ddl)

# COMMAND ----------

# 4. Gold View: Schadenquote & Portfolio-Übersicht
spark.sql(
    f"""
    CREATE OR REPLACE VIEW {CATALOG}.{SCHEMA}.schadenquote_uebersicht
    COMMENT 'Aggregierte Portfolio- und Schadenkennzahlen nach Sparte, Vertriebskanal und Bundesland (Gold-Sicht für BI & Genie)'
    AS
    WITH beitraege AS (
      SELECT
        p.sparte,
        k.vertriebskanal,
        k.bundesland,
        COUNT(DISTINCT p.police_id) AS anzahl_policen,
        COUNT(DISTINCT CASE WHEN p.status = 'Aktiv' THEN p.police_id END) AS aktive_policen,
        ROUND(SUM(CASE WHEN p.status = 'Aktiv' THEN p.jahresbeitrag_eur ELSE 0 END), 2) AS jahresbeitrag_aktiv_eur
      FROM {CATALOG}.{SCHEMA}.policen p
      JOIN {CATALOG}.{SCHEMA}.kunden k ON p.kunde_id = k.kunde_id
      GROUP BY p.sparte, k.vertriebskanal, k.bundesland
    ),
    schaeden_agg AS (
      SELECT
        s.sparte,
        k.vertriebskanal,
        k.bundesland,
        COUNT(DISTINCT s.schaden_id) AS anzahl_schaeden,
        ROUND(SUM(s.schadenhoehe_eur), 2) AS schadenhoehe_gesamt_eur,
        ROUND(SUM(s.auszahlungsbetrag_eur), 2) AS auszahlung_gesamt_eur,
        ROUND(AVG(s.bearbeitungsdauer_tage), 1) AS avg_bearbeitungsdauer_tage,
        SUM(CASE WHEN s.betrugsverdacht_flag THEN 1 ELSE 0 END) AS anzahl_betrugsverdacht
      FROM {CATALOG}.{SCHEMA}.schaeden s
      JOIN {CATALOG}.{SCHEMA}.kunden k ON s.kunde_id = k.kunde_id
      GROUP BY s.sparte, k.vertriebskanal, k.bundesland
    )
    SELECT
      b.sparte,
      b.vertriebskanal,
      b.bundesland,
      b.anzahl_policen,
      b.aktive_policen,
      b.jahresbeitrag_aktiv_eur,
      COALESCE(s.anzahl_schaeden, 0) AS anzahl_schaeden,
      COALESCE(s.schadenhoehe_gesamt_eur, 0.0) AS schadenhoehe_gesamt_eur,
      COALESCE(s.auszahlung_gesamt_eur, 0.0) AS auszahlung_gesamt_eur,
      s.avg_bearbeitungsdauer_tage,
      COALESCE(s.anzahl_betrugsverdacht, 0) AS anzahl_betrugsverdacht,
      CASE
        WHEN b.jahresbeitrag_aktiv_eur > 0
        THEN ROUND(COALESCE(s.auszahlung_gesamt_eur, 0.0) / (b.jahresbeitrag_aktiv_eur * 3.0) * 100.0, 1)
        ELSE NULL
      END AS schadenquote_3j_pct
    FROM beitraege b
    LEFT JOIN schaeden_agg s
      ON b.sparte = s.sparte
      AND b.vertriebskanal = s.vertriebskanal
      AND b.bundesland = s.bundesland
    """
)

summary = {
    "kunden": spark.table(f"{CATALOG}.{SCHEMA}.kunden").count(),
    "policen": spark.table(f"{CATALOG}.{SCHEMA}.policen").count(),
    "schaeden": spark.table(f"{CATALOG}.{SCHEMA}.schaeden").count(),
    "view_rows": spark.table(f"{CATALOG}.{SCHEMA}.schadenquote_uebersicht").count(),
}
print(summary)
dbutils.notebook.exit(json.dumps(summary))
