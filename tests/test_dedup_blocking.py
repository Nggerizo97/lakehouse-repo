# -*- coding: utf-8 -*-
"""El blocking por franja de área del dedup cross-portal no pierde pares.

Compara los pares de find_cross_portal_matches con los del join anterior
(solo ciudad + habitaciones, filtro de área después del join).

Ejecutar:  python -m pytest tests/test_dedup_blocking.py -q
Requiere PySpark y Java; si no están, la prueba se omite.
"""

import math
import os
import random
import sys

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src.dedup.dedup_cross_portal import (  # noqa: E402
    area_band_width,
    find_cross_portal_matches,
)

TOL = 0.10


@pytest.fixture(scope="module")
def spark():
    try:
        session = (
            SparkSession.builder.master("local[2]")
            .appName("test_dedup_blocking")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    except Exception as exc:  # sin Java, etc.
        pytest.skip(f"Spark no disponible: {exc}")
    yield session
    session.stop()


def _rows():
    rnd = random.Random(42)
    rows = []
    portals = ["fincaraiz", "metrocuadrado", "ciencuadras_usado", "properati"]
    # Casos límite: exactamente en la tolerancia y justo por fuera
    edge = [(100.0, 90.0), (100.0, 89.99), (2000.0, 1800.0), (10.0, 9.0), (55.5, 61.6666)]
    n = 0
    for x, y in edge:
        for area, portal in ((x, portals[0]), (y, portals[1])):
            rows.append((f"E{n}", portal, "bogota", 3, area))
            n += 1
    # Áreas aleatorias en todo el rango que deja Silver [10, 2000]
    for i in range(1500):
        area = round(math.exp(rnd.uniform(math.log(10), math.log(2000))), 2)
        rows.append((f"R{i}", rnd.choice(portals), rnd.choice(["bogota", "medellin"]),
                     rnd.choice([1, 2, 3]), area))
    # Áreas muy cercanas entre sí, para forzar muchos pares en las fronteras
    for i in range(300):
        area = round(rnd.uniform(78, 92), 3)
        rows.append((f"C{i}", rnd.choice(portals), "cali", 2, area))
    return rows


def _frame(spark):
    df = spark.createDataFrame(
        _rows(), "id_original string, fuente string, city_token string, habitaciones int, area_m2 double"
    )
    # Ubicación idéntica, sin baños ni precio: el único filtro que decide es el de área
    return (
        df.withColumn("location_tokens", F.array(F.lit("chapinero"), F.lit("alto")))
        .withColumn("ubicacion_raw", F.lit("Chapinero Alto"))
        .withColumn("banos", F.lit(None).cast("int"))
        .withColumn("precio_num", F.lit(None).cast("double"))
    )


def _old_pairs(df):
    a, b = df.alias("a"), df.alias("b")
    return {
        (r["ia"], r["ib"])
        for r in a.join(b, on=[
            F.col("a.city_token") == F.col("b.city_token"),
            F.col("a.habitaciones") == F.col("b.habitaciones"),
        ])
        .filter(
            (F.col("a.fuente") < F.col("b.fuente"))
            & (F.abs(F.col("a.area_m2") - F.col("b.area_m2"))
               / F.greatest(F.col("a.area_m2"), F.col("b.area_m2")) <= TOL)
        )
        .select(F.col("a.id_original").alias("ia"), F.col("b.id_original").alias("ib"))
        .collect()
    }


def test_band_width_covers_tolerance():
    w = area_band_width(TOL)
    assert w > -math.log(1 - TOL)
    with pytest.raises(ValueError):
        area_band_width(0)


def test_banded_join_returns_same_pairs(spark):
    df = _frame(spark)
    expected = _old_pairs(df)
    got_rows = find_cross_portal_matches(
        df, area_tolerance=TOL, location_sim_threshold=0.0,
        max_price_ratio=1e9, min_match_score=0.0,
    ).select("id_a", "id_b").collect()
    got = [(r["id_a"], r["id_b"]) for r in got_rows]

    assert len(expected) > 1000  # la muestra sí ejercita el join
    assert len(got) == len(set(got)), "un par apareció más de una vez"
    assert set(got) == expected
    # Los casos límite exactos se conservan; los de fuera, no
    assert ("E0", "E1") in expected or ("E1", "E0") in expected
    assert not ({("E2", "E3"), ("E3", "E2")} & expected)
