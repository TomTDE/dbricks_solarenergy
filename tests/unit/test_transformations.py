"""Unit-Tests fuer die ausgelagerten Transformationen der Solar-Pipeline.

Geprueft wird das Verhalten der Funktionen aus transformations.py gegenueber
festen Beispiel-DataFrames, mit einer lokalen Spark-Sitzung. Databricks wird
dafuer nicht benoetigt; die Tests laufen in GitHub Actions im Job 'unit'.
"""

from datetime import date, datetime, timezone

import pytest
from pyspark.sql.types import (
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from transformations import (
    benenne_kollisionen_um,
    de_number,
    drop_meta,
    en_number,
    gold_join,
    kollisions_spalten,
    stunde,
)

# Zeitformate aus den Task-Skripten: DWD (04, Strahlung) und MaStR (04,
# Realerzeugung).
FORMAT_DWD = "yyyyMMddHH:mm"
FORMAT_MASTR = "dd.MM.yyyy HH:mm"


def als_naive_utc(wert):
    """Zeitstempel aus Spark normalisieren.

    Je nach PySpark-Version liefert collect() naive oder zeitzonenbewusste
    datetime-Objekte; die Sitzung steht auf UTC.
    """
    if isinstance(wert, datetime) and wert.tzinfo is not None:
        return wert.astimezone(timezone.utc).replace(tzinfo=None)
    return wert


# ---------------------------------------------------------------------------
# de_number: deutsche Zahlenformate
# ---------------------------------------------------------------------------


def test_de_number_wandelt_deutsche_formate(spark):
    schema = StructType([StructField("rohwert", StringType())])
    daten = [
        ("1.234,56", 1234.56),  # Tausenderpunkt plus Dezimalkomma
        ("12,5", 12.5),  # einfaches Dezimalkomma
        ("0,05", 0.05),  # fuehrende Null
        ("  7,25 ", 7.25),  # fuehrende und folgende Leerzeichen
        ("1234", 1234.0),  # bereits kanonische Schreibweise
    ]
    df = spark.createDataFrame([(r,) for r, _ in daten], schema)
    ergebnis = df.select(de_number("rohwert").alias("zahl")).collect()

    for (rohwert, erwartet), zeile in zip(daten, ergebnis):
        assert zeile["zahl"] == pytest.approx(erwartet), f"unerwartet fuer {rohwert!r}"


def test_en_number_wandelt_dwd_fehlwert_zu_null(spark):
    """DWD kennzeichnet fehlende Messungen mit -999 (Datensatzbeschreibung)."""
    schema = StructType(
        [StructField("rohwert", StringType()), StructField("gueltig", StringType())]
    )
    df = spark.createDataFrame([("-999", "310.5")], schema)
    zeile = df.select(
        en_number("rohwert", fehlwert=-999).alias("zahl"),
        en_number("gueltig", fehlwert=-999).alias("kontrolle"),
    ).first()
    assert zeile["zahl"] is None
    assert zeile["kontrolle"] == pytest.approx(310.5)


def test_en_number_ohne_fehlwert_belaesst_minus_999(spark):
    """Ohne fehlwert-Parameter bleibt -999 ein gewoehnlicher Zahlenwert."""
    schema = StructType([StructField("rohwert", StringType())])
    df = spark.createDataFrame([("-999",)], schema)
    zeile = df.select(en_number("rohwert").alias("zahl")).first()
    assert zeile["zahl"] == pytest.approx(-999.0)


def test_en_number_englisches_format_wird_direkt_gecastet(spark):
    """Punkt-Dezimalzeichen wird ohne Umwege interpretiert (310.5)."""
    schema = StructType([StructField("rohwert", StringType())])
    df = spark.createDataFrame([("310.5",)], schema)
    zeile = df.select(en_number("rohwert").alias("zahl")).first()
    assert zeile["zahl"] == pytest.approx(310.5)


def test_de_number_leere_zeichenfolge_wird_null(spark):
    schema = StructType([StructField("rohwert", StringType())])
    df = spark.createDataFrame([("",)], schema)
    zeile = df.select(de_number("rohwert").alias("zahl")).first()
    assert zeile["zahl"] is None


# ---------------------------------------------------------------------------
# stunde: Trunkierung auf Stundenebene (Join-Schluessel beider Seiten)
# ---------------------------------------------------------------------------


def test_stunde_trunkiert_dwd_zeitstempel(spark):
    schema = StructType([StructField("MESS_DATUM", StringType())])
    df = spark.createDataFrame([("2025010112:34",)], schema)
    zeile = df.select(stunde("MESS_DATUM", FORMAT_DWD).alias("stunde")).first()
    assert als_naive_utc(zeile["stunde"]) == datetime(2025, 1, 1, 12, 0)


def test_stunde_trunkiert_mastr_zeitstempel(spark):
    schema = StructType([StructField("DatumVon", StringType())])
    df = spark.createDataFrame([("01.01.2025 12:34",)], schema)
    zeile = df.select(stunde("DatumVon", FORMAT_MASTR).alias("stunde")).first()
    assert als_naive_utc(zeile["stunde"]) == datetime(2025, 1, 1, 12, 0)


# ---------------------------------------------------------------------------
# drop_meta: technische Spalten
# ---------------------------------------------------------------------------


def test_drop_meta_entfernt_nur_technische_spalten(spark):
    schema = StructType(
        [
            StructField("wert", DoubleType()),
            StructField("_source_file", StringType()),
            StructField("_load_ts", TimestampType()),
        ]
    )
    df = spark.createDataFrame([(1.5, "pfad.csv", datetime(2025, 1, 1))], schema)
    ergebnis = drop_meta(df)
    assert ergebnis.columns == ["wert"]


# ---------------------------------------------------------------------------
# Kollisionsbehandlung des Joins
# ---------------------------------------------------------------------------


def test_kollisionen_bekommen_re_suffix(spark):
    links = spark.createDataFrame(
        [(datetime(2025, 1, 1, 12, 0), 2025)],
        StructType([StructField("stunde", TimestampType()), StructField("jahr", StringType())]),
    )
    rechts = spark.createDataFrame(
        [(datetime(2025, 1, 1, 12, 0), 2025, 4.2, "01.01.2025 12:00")],
        StructType(
            [
                StructField("stunde", TimestampType()),
                StructField("jahr", StringType()),
                StructField("Photovoltaik_MWh", DoubleType()),
                StructField("DatumVon", StringType()),
            ]
        ),
    )

    assert kollisions_spalten(links, rechts) == ["stunde", "jahr"]

    ergebnis = benenne_kollisionen_um(links, rechts)
    assert sorted(ergebnis.columns) == [
        "DatumVon",
        "Photovoltaik_MWh",
        "jahr_re",
        "stunde_re",
    ]


# ---------------------------------------------------------------------------
# gold_join: vollstaendige Join-Logik auf Beispieldaten
# ---------------------------------------------------------------------------


def test_gold_join_verbindet_nur_zeitraum_aktive_stationen(spark):
    """Ein kompakter Lauf der Gold-Logik mit drei Silver-artigen Frames.

    Erwartet:
    - nur Messungen von Stationen, deren Zeitraum den Messtag umschließt
    - Equi-Join auf Stunde, ohne technische Spalten im Ergebnis
    - Kollisionsspalten der Realerzeugung tragen das Suffix '_re'
    """
    schema_stationen = StructType(
        [
            StructField("StationsID", StringType()),
            StructField("von_datum_d", DateType()),
            StructField("bis_datum_d", DateType()),
            StructField("_load_ts", TimestampType()),
        ]
    )
    df_stationen = spark.createDataFrame(
        [
            ("00003", date(2020, 1, 1), date(2030, 12, 31), datetime(2025, 1, 1)),
            ("00042", date(2015, 1, 1), date(2019, 12, 31), datetime(2025, 1, 1)),
        ],
        schema_stationen,
    )

    schema_stunden = StructType(
        [
            StructField("STATIONS_ID", StringType()),
            StructField("MESS_DATUM_DATE", DateType()),
            StructField("stunde", TimestampType()),
            StructField("jahr", StringType()),
            StructField("ATMO_LBERG", DoubleType()),
            StructField("_source_file", StringType()),
        ]
    )
    df_stunden = spark.createDataFrame(
        [
            ("00003", date(2025, 1, 1), datetime(2025, 1, 1, 12, 0), "2025", 1.2, "stunden.csv"),
            ("00003", date(2025, 1, 1), datetime(2025, 1, 1, 13, 0), "2025", 1.3, "stunden.csv"),
            ("00042", date(2025, 1, 1), datetime(2025, 1, 1, 12, 0), "2025", 1.4, "stunden.csv"),
        ],
        schema_stunden,
    )

    schema_realerzeugung = StructType(
        [
            StructField("stunde", TimestampType()),
            StructField("jahr", StringType()),
            StructField("Photovoltaik_MWh", DoubleType()),
            StructField("_source_file", StringType()),
        ]
    )
    df_realerzeugung = spark.createDataFrame(
        [
            (datetime(2025, 1, 1, 12, 0), "2025", 1234.56, "realerzeugung.csv"),
            (datetime(2025, 1, 1, 13, 0), "2025", 2000.0, "realerzeugung.csv"),
        ],
        schema_realerzeugung,
    )

    ergebnis = gold_join(df_stunden, df_stationen, df_realerzeugung)

    zeilen = ergebnis.collect()
    assert len(zeilen) == 2, "Station 00042 liegt mit dem Messtag ausserhalb ihres Zeitraums"

    spalten = set(ergebnis.columns)
    assert "_source_file" not in spalten and "_load_ts" not in spalten
    assert "stunde_re" in spalten and "jahr_re" in spalten

    nach_stunde = {als_naive_utc(z["stunde"]): z for z in zeilen}
    zeile_12 = nach_stunde[datetime(2025, 1, 1, 12, 0)]
    assert zeile_12["STATIONS_ID"] == "00003"
    assert zeile_12["Photovoltaik_MWh"] == pytest.approx(1234.56)
    assert zeile_12["jahr_re"] == "2025"
    assert zeile_12["ATMO_LBERG"] == pytest.approx(1.2)
