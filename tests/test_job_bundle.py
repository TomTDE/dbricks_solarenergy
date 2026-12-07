"""Validierung des Databricks-Job-Bundles (dbricks_job_dwd.txt).

Geprueft werden ohne Databricks-Zugriff:
- Aufgabenkette download -> unzip -> bronze -> silver -> gold (depends_on)
- referenzierte Python-Dateien existieren im Repository
- einheitlicher Workspace-Praefix in allen Aufgaben
- environment_key jeder Aufgabe ist in den Umgebungen definiert
"""

from __future__ import annotations

import os
from pathlib import Path

REPO_WURZEL = Path(os.environ.get("REPO_ROOT", Path(__file__).resolve().parents[1]))
BUNDLE_DATEI = "dbricks_job_dwd.txt"

# Reihenfolge der Task-Skripte im Job; muss der Medallion-Kette entsprechen.
ERWARTETE_KETTE = [
    "01_download.py",
    "02_unzip.py",
    "03_bronze_ingest.py",
    "04_silver_clean.py",
    "05_gold_join.py",
]


# ---------------------------------------------------------------------------
# YAML-Einbindung
# ---------------------------------------------------------------------------

def _lade_yaml(text: str) -> dict:
    try:
        import yaml  # noqa: PLC0415
    except ImportError:
        return _mini_yaml(text)
    return yaml.safe_load(text)


def _skalar(roh: str):
    wert = roh.strip()
    if len(wert) >= 2 and wert[0] == wert[-1] and wert[0] in "\"'":
        return wert[1:-1]
    return wert


def _mini_yaml(text: str) -> dict:
    """Reduzierter Parser fuer das flache Bundle-Format.

    Unterstuetzt Mappings, Listen sowie verschachtelte Bloecke mit
    2er-Einzug; Kommentazeilen werden uebersprungen. Fuer die allgemeine
    YAML-Verarbeitung ist PyYAML zu verwenden; dieser Fallback deckt
    ausschliesslich das dokumentierte Format von dbricks_job_dwd.txt ab.
    """
    zeilen = [
        z.rstrip()
        for z in text.splitlines()
        if z.strip() and not z.strip().startswith("#")
    ]

    def parse_mapping(pos: int, einzug: int):
        ergebnis: dict = {}
        while pos < len(zeilen):
            zeile = zeilen[pos]
            aktueller = len(zeile) - len(zeile.lstrip())
            if aktueller < einzug:
                break
            if aktueller > einzug:
                raise ValueError(f"Unerwarteter Einzug: {zeile!r}")
            inhalt = zeile.strip()
            if inhalt.startswith("- "):
                raise ValueError(f"Listeneintrag im Mapping unerwartet: {zeile!r}")
            schluessel, rest = inhalt.split(":", 1)
            schluessel = schluessel.strip()
            rest = rest.strip()
            pos += 1
            if rest:
                ergebnis[schluessel] = _skalar(rest)
                continue
            if pos < len(zeilen):
                kind_einzug = len(zeilen[pos]) - len(zeilen[pos].lstrip())
                if kind_einzug > einzug:
                    if zeilen[pos].lstrip().startswith("- "):
                        wert, pos = parse_liste(pos, kind_einzug)
                    else:
                        wert, pos = parse_mapping(pos, kind_einzug)
                    ergebnis[schluessel] = wert
                    continue
            ergebnis[schluessel] = None
        return ergebnis, pos

    def parse_liste(pos: int, einzug: int):
        eintraege: list = []
        while pos < len(zeilen):
            zeile = zeilen[pos]
            aktueller = len(zeile) - len(zeile.lstrip())
            if aktueller < einzug or not zeile.lstrip().startswith("- "):
                break
            if aktueller > einzug:
                raise ValueError(f"Unerwarteter Einzug: {zeile!r}")
            rest = zeile.strip()[2:].strip()
            pos += 1
            if ":" in rest:
                schluessel, wert = rest.split(":", 1)
                eintrag = {schluessel.strip(): _skalar(wert)}
                weiter, pos = parse_mapping(pos, einzug + 2)
                eintrag.update(weiter)
                eintraege.append(eintrag)
            else:
                eintraege.append(_skalar(rest))
        return eintraege, pos

    if not zeilen:
        return {}
    wurzel, _ = parse_mapping(0, len(zeilen[0]) - len(zeilen[0].lstrip()))
    return wurzel


# ---------------------------------------------------------------------------
# Hilfsfunktionen
# ---------------------------------------------------------------------------

def _job() -> dict:
    pfad = REPO_WURZEL / BUNDLE_DATEI
    assert pfad.is_file(), f"Bundle-Datei fehlt: {pfad}"
    bundle = _lade_yaml(pfad.read_text(encoding="utf-8"))
    jobs = bundle["resources"]["jobs"]
    assert jobs, "Bundle enthaelt keinen Job"
    return next(iter(jobs.values()))


def _aufgaben() -> list[dict]:
    aufgaben = _job()["tasks"]
    assert aufgaben, "Job enthaelt keine Aufgaben"
    return aufgaben


def _python_datei(aufgabe: dict) -> str:
    return aufgabe["spark_python_task"]["python_file"]


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

def test_bundle_ladbar() -> None:
    job = _job()
    assert job["tasks"], "Job enthaelt keine Aufgaben"


def test_aufgabenkette_linear() -> None:
    aufgaben = _aufgaben()
    dateinamen = [Path(_python_datei(a)).name for a in aufgaben]
    assert dateinamen == ERWARTETE_KETTE, (
        f"Aufgabenkette weicht ab: {dateinamen} != {ERWARTETE_KETTE}"
    )
    for i, aufgabe in enumerate(aufgaben):
        abhaengigkeiten = [d["task_key"] for d in aufgabe.get("depends_on", [])]
        if i == 0:
            assert not abhaengigkeiten, (
                f"Erste Aufgabe {aufgabe['task_key']} darf keine Abhaengigkeit haben"
            )
        else:
            erwartet = aufgaben[i - 1]["task_key"]
            assert abhaengigkeiten == [erwartet], (
                f"{aufgabe['task_key']} muss von {erwartet} abhaengen, "
                f"hat aber {abhaengigkeiten}"
            )


def test_bundle_referenzierte_dateien_existieren() -> None:
    for aufgabe in _aufgaben():
        name = Path(_python_datei(aufgabe)).name
        assert (REPO_WURZEL / name).is_file(), (
            f"Im Bundle referenzierte Datei fehlt im Repository: {name}"
        )


def test_workspace_praefix_einheitlich() -> None:
    ordner = {str(Path(_python_datei(a)).parent) for a in _aufgaben()}
    assert len(ordner) == 1, (
        f"Aufgaben zeigen in verschiedene Workspace-Ordner: {sorted(ordner)}. "
        "Nach Ordnerumbenennungen muessen alle Pfade im Bundle angepasst werden."
    )


def test_umgebungen_definiert() -> None:
    job = _job()
    definiert = {e["environment_key"] for e in job["environments"]}
    for aufgabe in job["tasks"]:
        schluessel = aufgabe["environment_key"]
        assert schluessel in definiert, (
            f"Umgebung {schluessel} der Aufgabe {aufgabe['task_key']} "
            "ist nicht unter environments definiert"
        )
