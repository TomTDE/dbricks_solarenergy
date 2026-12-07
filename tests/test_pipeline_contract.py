"""Strukturvertragstests fuer den DWD-Solar-Workflow (Databricks).

Die Task-Skripte lassen sich ausserhalb von Databricks nicht ausfuehren
(dbutils und spark existieren nur im Cluster), aber vollstaendig parsen.
Diese Tests sichern mit 'ast' die Vertraege, von denen der Workflow
abhaengt: Widget-Parameter je Task, Medallion-Tabellennamen, Join-Schluessel
und die Herausnahme technischer Spalten aus dem Gold-Layer.

Ausfuehrung: pytest tests -v
"""

from __future__ import annotations

import ast
import os
import re
from pathlib import Path

# Repository-Wurzel; per Umgebungsvariable ueberschreibbar (z. B. fuer
# Pruefungen gegen eine Arbeitskopie ohne Einbindung der Tests ins Repo).
REPO_WURZEL = Path(os.environ.get("REPO_ROOT", Path(__file__).resolve().parents[1]))

AUFGABEN_DATEIEN = [
    "01_download.py",
    "02_unzip.py",
    "03_bronze_ingest.py",
    "04_silver_clean.py",
    "05_gold_join.py",
]

# Widget-Parameter je Task: jedes im Job-Bundle referenzierte Skript muss
# diese Parameter via dbutils.widgets definieren, sonst bricht der Lauf.
WIDGET_VERTRAG = {
    "01_download.py": {
        "catalog",
        "schema",
        "volume",
        "subfolder",
        "max_workers",
        "create_volume",
        "skip_existing",
    },
    "02_unzip.py": {
        "catalog",
        "schema",
        "volume",
        "subfolder",
        "dest_folder",
        "mastr_folder",
        "mastr_zip",
        "mastr_dest_folder",
    },
    "03_bronze_ingest.py": {
        "catalog",
        "schema",
        "volume",
        "dest_folder",
        "realerz_path",
    },
    "04_silver_clean.py": {"catalog", "schema"},
    "05_gold_join.py": {"catalog", "schema", "year", "target_table"},
}

BRONZE_TABELLEN = [
    "solar_stunden_bronze",
    "solar_stationen_bronze",
    "realerzeugung_bronze",
]
SILVER_TABELLEN = [
    "solar_stunden_silver",
    "solar_stationen_silver",
    "realerzeugung_silver",
]

# Technische Spalten, die Bronze anhaengt (_metadata.file_path bzw.
# Ladestempel). Sie muessen im Gold-Join herausgefiltert werden.
META_SPALTEN = {"_source_file", "_load_ts"}


def _ast(datei: str) -> ast.Module:
    pfad = REPO_WURZEL / datei
    assert pfad.is_file(), f"Task-Datei fehlt: {pfad}"
    return ast.parse(pfad.read_text(encoding="utf-8"))


def _quelltext(datei: str) -> str:
    return ast.unparse(_ast(datei))


def _widget_namen(baum: ast.Module) -> set[str]:
    """Erste Argumente aller dbutils.widgets.text/dropdown-Aufrufe."""
    namen: set[str] = set()
    for knoten in ast.walk(baum):
        if not isinstance(knoten, ast.Call):
            continue
        func = knoten.func
        if (
            isinstance(func, ast.Attribute)
            and func.attr in ("text", "dropdown")
            and isinstance(func.value, ast.Attribute)
            and func.value.attr == "widgets"
            and knoten.args
            and isinstance(knoten.args[0], ast.Constant)
            and isinstance(knoten.args[0].value, str)
        ):
            namen.add(knoten.args[0].value)
    return namen


def test_task_dateien_vorhanden() -> None:
    for datei in AUFGABEN_DATEIEN:
        assert (REPO_WURZEL / datei).is_file(), f"Task-Datei fehlt: {datei}"


def test_widget_parameter_vertrag() -> None:
    for datei, erwartet in WIDGET_VERTRAG.items():
        fehlen = erwartet - _widget_namen(_ast(datei))
        assert not fehlen, f"{datei}: Widget-Parameter fehlen: {sorted(fehlen)}"


def test_bronze_schreibt_erwartete_tabellen() -> None:
    quelltext = _quelltext("03_bronze_ingest.py")
    for tabelle in BRONZE_TABELLEN:
        assert tabelle in quelltext, f"Bronze-Tabelle fehlt: {tabelle}"
    assert "saveAsTable" in quelltext, "Bronze schreibt nicht via saveAsTable"


def test_silver_liest_bronze_und_schreibt_silver() -> None:
    quelltext = _quelltext("04_silver_clean.py")
    for tabelle in BRONZE_TABELLEN:
        assert tabelle in quelltext, f"Silver liest Bronze-Tabelle nicht: {tabelle}"
    for tabelle in SILVER_TABELLEN:
        assert tabelle in quelltext, f"Silver-Tabelle fehlt: {tabelle}"


def test_gold_liest_silver_join_auf_stunde() -> None:
    quelltext = _quelltext("05_gold_join.py")
    for tabelle in SILVER_TABELLEN:
        assert tabelle in quelltext, f"Gold liest Silver-Tabelle nicht: {tabelle}"
    assert "saveAsTable" in quelltext, "Gold schreibt nicht via saveAsTable"
    assert "stunde" in quelltext, "Join-Schluessel 'stunde' fehlt im Gold-Join"


def test_technische_spalten_bleiben_nicht_im_gold() -> None:
    """META_COLS in 05 muss die Spalten treffen, die Bronze (03) anhaengt.

    Bronze ergaenzt jede Tabelle um _source_file und _load_ts. Silver
    entfernt diese Spalten nicht vollstaendig, daher filtert der Gold-Join
    ueber META_COLS. Falsch gesetzte Namen fuehren dazu, dass
    Lade-Metadaten in die Gold-Tabelle solar_pv_compare fliessen.
    """
    quelltext = _quelltext("05_gold_join.py")
    treffer = re.search(r"META_COLS\s*=\s*\{([^}]*)\}", quelltext)
    assert treffer, "META_COLS-Definition fehlt in 05_gold_join.py"
    inhalt = treffer.group(1).replace("'", '"')
    for spalte in META_SPALTEN:
        assert f'"{spalte}"' in inhalt, (
            f"Technische Spalte {spalte} fehlt in META_COLS. "
            "Erwartet: META_COLS = {'_source_file', '_load_ts'} "
            "(mit Unterstrich-Praefix, so wie Bronze sie anlegt)."
        )
