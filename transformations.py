"""Reine Transformationen der DWD-Solar-Pipeline.

Dieses Modul enthaelt die fachlichen Transformationen aus den Task-Skripten
04_silver_clean.py und 05_gold_join.py als eigenstaendige Funktionen. Es
importiert ausschliesslich pyspark und damit weder dbutils noch eine
Databricks-Sitzung, sodass die Funktionen in GitHub Actions mit einer
lokalen Spark-Sitzung getestet werden koennen.

Die Task-Skripte koennen diese Funktionen uebernehmen, indem sie das Modul
importieren (die Datei liegt im selben Workspace-Ordner und steht damit im
Suchpfad des Task-Skripts):

    from transformations import de_number, dwd_number, drop_meta

Der Gold-Join in 05_gold_join.py entspricht exakt der Funktion gold_join
dieses Moduls, einschliesslich der META_COLS-Bereinigung.

Zahlenformate je Quelle (ADR-002): Die Realisierte Erzeugung liegt im
deutschen Format vor (Dezimalkomma, optional Tausenderpunkte) und wird ueber
de_number gelesen. Die DWD-Stundenwerte liegen im englischen Format vor
(Punkt-Dezimalzeichen, keine Tausenderpunkte) und werden ueber dwd_number
gelesen, das zusaetzlich die DWD-Fehlkennung -999 zu NULL konvertiert. Die
beiden Formate duerfen nicht denselben Parser durchlaufen: de_number
entfernt zunaechst alle Punkte und verschiebt dadurch Punkt-Dezimalwerte um
den Faktor 10 je Dezimalstelle (aus 310.5 wird 3105).
"""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Technische Spalten, die Bronze anhaengt. Sie gehoeren nicht in den
# Gold-Layer; die Namen muessen mit den in 03_bronze_ingest.py angelegten
# Spalten uebereinstimmen (mit Unterstrich-Praefix).
META_COLS = {"_source_file", "_load_ts"}

# Fehlkennung des DWD in den Stundenwerten der Solarstrahlung; laut
# Datensatzbeschreibung steht -999 fuer einen fehlenden Messwert.
DWD_FEHLWERT = -999.0

# Suffix fuer umbenannte Namenskollisionen der rechten Join-Seite.
JOIN_SUFFIX = "_re"

# Schluessel des Stundenequi-Joins zwischen Strahlung und Realerzeugung.
JOIN_SCHLUESSEL = "stunde"


def de_number(spalte: str) -> Column:
    """Spalte im deutschen Zahlenformat (1.234,56) in double umwandeln.

    Entfernt Tausenderpunkte, ersetzt das Dezimalkomma durch einen Punkt
    und wandelt das Ergebnis nach double. Leere Zeichenfolgen werden zu
    NULL. Entspricht der Funktion aus 04_silver_clean.py.

    Ausschliesslich fuer deutsche Quellen verwenden (Realisierte
    Erzeugung). Fuer die Punkt-Dezimalwerte der DWD-Quelle ist dwd_number
    zustaendig; de_number wuerde deren Dezimalstelle verschieben. Ein
    Regressionstest haelt dieses Verhalten fest.
    """
    ohne_punkte = F.regexp_replace(F.trim(F.col(spalte)), r"\.", "")
    bereinigt = F.regexp_replace(ohne_punkte, ",", ".")
    return F.when(bereinigt == "", F.lit(None)).otherwise(bereinigt.cast("double"))


def en_number(spalte: str) -> Column:
    """Spalte im englischen Zahlenformat (310.5) in double umwandeln.

    Das Punkt-Dezimalzeichen wird direkt vom Cast interpretiert; es werden
    weder Punkte entfernt noch Kommata ersetzt. Leere Zeichenfolgen werden
    zu NULL. Fuer Quellen ohne Tausenderpunkte (DWD-Stundenwerte).
    """
    bereinigt = F.trim(F.col(spalte))
    return F.when(bereinigt == "", F.lit(None)).otherwise(bereinigt.cast("double"))


def dwd_number(spalte: str) -> Column:
    """DWD-Messspalte (Punkt-Dezimal) lesen und Fehlkennung zu NULL machen.

    Wendet en_number an und konvertiert anschliessend die DWD-Fehlkennung
    -999 zu NULL, sodass fehlende Messungen im Silver-Layer als NULL und
    nicht als Zahl gefuehrt werden. Zustaendig fuer die Messspalten der
    DWD-Stundenwerte (ATMO_LBERG, FD_LBERG, FG_LBERG, SD_LBERG, ZENIT).
    """
    zahl = en_number(spalte)
    return F.when(zahl == DWD_FEHLWERT, F.lit(None)).otherwise(zahl)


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
