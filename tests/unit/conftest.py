"""Fixtures fuer die Unit-Tests der Transformationen."""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Lokale Spark-Sitzung fuer die Tests; kein Databricks noetig.

    ANSI-Modus explizit deaktivieren: die Produktionspipeline laeuft auf
    dem Databricks-Standard, und das Verhalten von Casts auf ungueltige
    Werte soll in den Tests deterministisch sein (NULL statt Fehler).
    Zeitzone UTC, damit Zeitstempel-Vergleiche eindeutig sind.
    """
    sitzung = (
        SparkSession.builder.master("local[2]")
        .appName("solarenergy-unit-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield sitzung
    sitzung.stop()
