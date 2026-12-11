"""Reine Transformationen der DWD-Solar-Pipeline.

Dieses Modul enthaelt die fachlichen Transformationen aus den Task-Skripten
04_silver_clean.py und 05_gold_join.py als eigenstaendige Funktionen. Es
importiert ausschliesslich pyspark und damit weder dbutils noch eine
Databricks-Sitzung, sodass die Funktionen in GitHub Actions mit einer
lokalen Spark-Sitzung getestet werden koennen.

Die Task-Skripte koennen diese Funktionen uebernehmen, indem sie das Modul
importieren (die Datei liegt im selben Workspace-Ordner und steht damit im
Suchpfad des Task-Skripts):

    from transformations import de_number, drop_meta

Der Gold-Join in 05_gold_join.py entspricht exakt der Funktion gold_join
dieses Moduls, einschliesslich der META_COLS-Bereinigung.
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Technische Spalten, die Bronze anhaengt. Sie gehoeren nicht in den
# Gold-Layer; die Namen muessen mit den in 03_bronze_ingest.py angelegten
# Spalten uebereinstimmen (mit Unterstrich-Praefix).
META_COLS = {"_source_file", "_load_ts"}

# Suffix fuer umbenannte Namenskollisionen der rechten Join-Seite.
JOIN_SUFFIX = "_re"

# Schluessel des Stundenequi-Joins zwischen Strahlung und Realerzeugung.
JOIN_SCHLUESSEL = "stunde"

# Kennzeichnung fehlender Werte im stuendlichen DWD-Strahlungsprodukt
# (Datensatzbeschreibung: Fehlwert = -999 fuer ATMO_LBERG, FD_LBERG, FG_LBERG
# und SD_LBERG). Die Pipeline wandelt sie an der Silver-Schicht zu NULL.
DWD_FEHLWERT = -999


def de_number(spalte: str) -> Column:
    """Spalte im deutschen Zahlenformat (1.234,56) in double umwandeln.

    Entfernt Tausenderpunkte, ersetzt das Dezimalkomma durch einen Punkt
    und wandelt das Ergebnis nach double. Leere Zeichenfolgen werden zu
    NULL. Entspricht der Funktion aus 04_silver_clean.py; genutzt fuer
    die MaStR-Spalten der Realerzeugung, die keinen Fehlwert kennt.
    """
    bereinigt = F.regexp_replace(F.regexp_replace(F.trim(F.col(spalte)), r"\.", ""), ",", ".")
    return F.when(bereinigt == "", F.lit(None)).otherwise(bereinigt.cast("double"))


def en_number(spalte: str, fehlwert: float | None = None) -> Column:
    """Spalte im englischen Zahlenformat (310.5) in double umwandeln.

    Das Punkt-Dezimalzeichen wird direkt vom Cast interpretiert; es werden
    weder Punkte entfernt noch Kommata ersetzt. Leere Zeichenfolgen werden
    zu NULL. Entspricht der Funktion aus 04_silver_clean.py; genutzt fuer
    die DWD-Stundenspalten (ATMO_LBERG, FD_LBERG, FG_LBERG, SD_LBERG).

    fehlwert: Kennzeichnung fehlender Werte der Quelle (DWD-Stundenwerte:
    -999 laut Datensatzbeschreibung). Werte, die nach der Umwandlung dem
    Fehlwert entsprechen, werden zu NULL. Bei None (Voreinstellung) bleibt
    jeder Zahlenwert unangetastet.
    """
    bereinigt = F.trim(F.col(spalte))
    zahl = F.when(bereinigt == "", F.lit(None)).otherwise(bereinigt.cast("double"))
    if fehlwert is not None:
        zahl = F.when(zahl == fehlwert, F.lit(None)).otherwise(zahl)
    return zahl


def stunde(spalte: str, zeitformat: str) -> Column:
    """Zeitstempel-Spalte auf die Stunde trunkieren.

    Wird auf beiden Seiten des Gold-Joins verwendet, damit Strahlung und
    Realerzeugung auf Stundenebene vergleichbar sind.
    """
    return F.date_trunc("hour", F.to_timestamp(F.col(spalte), zeitformat))


def drop_meta(df: DataFrame) -> DataFrame:
    """Technische Spalten (META_COLS) aus einem DataFrame entfernen."""
    return df.drop(*[c for c in df.columns if c in META_COLS])


def kollisions_spalten(links: DataFrame, rechts: DataFrame) -> list[str]:
    """Spaltennamen der rechten Seite, die es auch links gibt.

    Der Join-Schluessel 'stunde' ist ausdruecklich eingeschlossen, da er
    auf der rechten Seite zu 'stunde_re' umbenannt wird.
    """
    links_namen = set(links.columns)
    return [c for c in rechts.columns if c in links_namen]


def benenne_kollisionen_um(links: DataFrame, rechts: DataFrame) -> DataFrame:
    """Namenskollisionen der rechten Seite mit Suffix versehen.

    Entspricht der Umbenennungslogik in 05_gold_join.py: jede Spalte der
    rechten Seite, die es auch links gibt, erhaelt das Suffix '_re'
    (aus 'stunde' wird 'stunde_re').
    """
    df = rechts
    for c in kollisions_spalten(links, rechts):
        df = df.withColumnRenamed(c, f"{c}{JOIN_SUFFIX}")
    return df


def gold_join(
    df_stunden: DataFrame, df_stationen: DataFrame, df_realerzeugung: DataFrame
) -> DataFrame:
    """Gold-Join: Strahlung x Stationszeitraum x Realerzeugung.

    Repliziert die Logik aus 05_gold_join.py:
    1. Metadaten auf allen Seiten entfernen.
    2. Strahlung mit Stationen ueber Stations-ID und Messzeitraum innen
       joinen.
    3. Kollisionen der Realerzeugung umbenennen (stunde -> stunde_re).
    4. Equi-Join auf Stundenebene.
    """
    df_solar = (
        drop_meta(df_stunden)
        .alias("links")
        .join(
            drop_meta(df_stationen).alias("stationen"),
            on=(
                (F.col("links.STATIONS_ID") == F.col("stationen.StationsID"))
                & (F.col("links.MESS_DATUM_DATE") >= F.col("stationen.von_datum_d"))
                & (F.col("links.MESS_DATUM_DATE") <= F.col("stationen.bis_datum_d"))
            ),
            how="inner",
        )
    )

    df_rechts = benenne_kollisionen_um(df_solar, drop_meta(df_realerzeugung))
    return df_solar.join(
        df_rechts,
        on=F.col(JOIN_SCHLUESSEL) == F.col(f"{JOIN_SCHLUESSEL}{JOIN_SUFFIX}"),
        how="inner",
    )
