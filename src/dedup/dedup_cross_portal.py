"""
Módulo de Deduplicación Cross-Portal — Lakehouse Inmobiliario Colombia

Identifica el mismo inmueble publicado en múltiples portales
y convierte duplicados en inteligencia de precios.

Pipeline: Silver (normalizado) → Dedup Cross-Portal → Gold (limpio + inteligencia)
"""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, ArrayType
import math
import unicodedata
import re

try:
    from geography_catalog import CITY_ALIAS_TO_CANONICAL, CITY_TO_MARKET, SORTED_CITY_ALIASES
except Exception:
    CITY_ALIAS_TO_CANONICAL = {}
    CITY_TO_MARKET = {}
    SORTED_CITY_ALIASES = []


def _safe_cache(df: DataFrame) -> DataFrame:
    """Cache a DataFrame if the cluster supports it; no-op on serverless."""
    try:
        return df.cache()
    except Exception:
        return df


# ─────────────────────────────────────────────────────────────────
# 1. NORMALIZACIÓN DE UBICACIÓN
# ─────────────────────────────────────────────────────────────────

def get_normalize_location_col(col):
    """Limpia y normaliza ubicaciones usando funciones nativas de Spark."""
    # 1. Quitar acentos (traducción simple de caracteres) y minúsculas
    translated = F.translate(F.lower(col), "áéíóúüñ", "aeiouun")
    # 2. Reemplazar ruido
    no_noise = F.regexp_replace(translated, r"\b(d\.c\.|d\.c|dc|colombia|departamento|municipio)\b", "")
    # 3. Cambiar puntuación por espacios
    no_punc = F.regexp_replace(no_noise, r"[,\-–—/|·•()]+", " ")
    # 4. Colapsar espacios múltiples y recortar bordes
    return F.trim(F.regexp_replace(no_punc, r"\s+", " "))


def get_extract_city_col(col):
    """Extrae token de ciudad buscando en catálogos usando lógica when nativa de Spark."""
    col_loc = F.concat(F.lit(" "), F.trim(col), F.lit(" "))
    expr = None
    
    for alias in SORTED_CITY_ALIASES:
        canonical = CITY_ALIAS_TO_CANONICAL.get(alias, alias)
        cond = col_loc.contains(f" {alias} ")
        if expr is None:
            expr = F.when(cond, F.lit(canonical))
        else:
            expr = expr.when(cond, F.lit(canonical))
            
    # Fallback defensivo si no se pudo cargar el catálogo externo.
    fallback_cities = [
        "bogota", "medellin", "cali", "barranquilla", "cartagena",
        "bucaramanga", "pereira", "manizales", "cucuta", "ibague",
        "santa marta", "villavicencio", "pasto", "monteria", "neiva",
        "armenia", "popayan", "valledupar", "sincelejo", "tunja",
        "envigado", "sabaneta", "itagui", "bello", "soacha",
        "chia", "zipaquira", "cajica", "cota", "funza",
        "mosquera", "tocancipa", "la calera", "sopo",
        "rionegro", "girardot", "floridablanca", "piedecuesta",
    ]
    for city in fallback_cities:
        cond = col_loc.contains(city)
        if expr is None:
            expr = F.when(cond, F.lit(city))
        else:
            expr = expr.when(cond, F.lit(city))
            
    if expr is None:
        return F.lit("otra_ciudad")
    return expr.otherwise(F.lit("otra_ciudad"))


def get_map_city_market_col(col):
    """Mapea ciudades a mercados usando transformaciones nativas."""
    expr = None
    for k, v in CITY_TO_MARKET.items():
        cond = (col == k)
        if expr is None:
            expr = F.when(cond, F.lit(v))
        else:
            expr = expr.when(cond, F.lit(v))
            
    if expr is None:
        return F.lit("mercado_otro")
    return expr.otherwise(F.lit("mercado_otro"))


def get_location_tokens_col(col):
    """Crea un array de tokens eliminando aquellos de longitud menor a 3."""
    return F.filter(F.split(col, " "), lambda x: F.length(x) > 2)


def get_normalizar_tipo_col(col):
    """Clasifica tipos de inmueble en 6 categorías estándar."""
    t = F.lower(F.trim(col))
    return (
        F.when(t.rlike("apto|apart|piso|estudio|loft|penthouse|duplex"), F.lit("apartamento"))
        .when(t.rlike("finca|cabana|cabañ|recreo"), F.lit("finca"))
        .when(t.rlike("casa|chalet|villa"), F.lit("casa"))
        .when(t.rlike("oficin|consultori"), F.lit("oficina"))
        .when(t.rlike("local|bodega|comerci|nave"), F.lit("local_comercial"))
        .when(t.rlike("lote|terreno|parcela"), F.lit("lote"))
        .otherwise(F.lit("otro"))
    )


# ─────────────────────────────────────────────────────────────────
# 2. PREPARACIÓN PARA MATCHING
# ─────────────────────────────────────────────────────────────────

def prepare_for_matching(df_silver: DataFrame) -> DataFrame:
    # ── Gate: dedup intra-portal antes de matching cross-portal ──
    # Elimina snapshots temporales del mismo listing (mismo portal + id)
    # que inflarían falsos positivos y duplicados en Gold.
    if "fecha_extraccion" in df_silver.columns and "id_original" in df_silver.columns:
        from pyspark.sql import Window as _W
        _w_intra = _W.partitionBy("fuente", "id_original").orderBy(
            F.desc("fecha_extraccion"))
        _n_pre = df_silver.count()
        df_silver = (
            df_silver
            .withColumn("_intra_rank", F.row_number().over(_w_intra))
            .filter(F.col("_intra_rank") == 1)
            .drop("_intra_rank")
        )
        _n_post = df_silver.count()
        if _n_pre != _n_post:
            print(f"  🧹 Dedup intra-portal (pre-matching): {_n_pre:,} → {_n_post:,} "
                  f"(-{_n_pre - _n_post:,})")

    return (
        df_silver
        .withColumn("ubicacion_norm", get_normalize_location_col(F.col("ubicacion_raw")))
        .withColumn(
            "city_token",
            F.when(
                F.col("city_token").isNotNull() & (F.length(F.trim(F.col("city_token"))) > 0),
                F.col("city_token")
            ).otherwise(get_extract_city_col(F.col("ubicacion_norm")))
        )
        .withColumn(
            "market_token",
            F.when(
                F.col("market_token").isNotNull() & (F.length(F.trim(F.col("market_token"))) > 0),
                F.col("market_token")
            ).otherwise(get_map_city_market_col(F.col("city_token")))
        )
        .withColumn("location_tokens", get_location_tokens_col(F.col("ubicacion_norm")))
        .withColumn("tipo_inmueble", get_normalizar_tipo_col(F.col("tipo_inmueble")))
        .withColumn("data_completeness",
            F.when(F.col("area_m2").isNotNull(), F.lit(1)).otherwise(F.lit(0)) +
            F.when(F.col("habitaciones").isNotNull(), F.lit(1)).otherwise(F.lit(0)) +
            F.when(F.col("banos").isNotNull(), F.lit(1)).otherwise(F.lit(0)) +
            F.when(F.col("garajes").isNotNull(), F.lit(1)).otherwise(F.lit(0)) +
            F.when(F.col("titulo").isNotNull() & (F.length(F.col("titulo")) > 5), F.lit(1)).otherwise(F.lit(0))
        )
    )


# ─────────────────────────────────────────────────────────────────
# 3. BLOCKING + MATCHING
# ─────────────────────────────────────────────────────────────────

def area_band_width(area_tolerance: float) -> float:
    """Ancho (en log(area)) de las franjas de área usadas como clave del join.

    Dos áreas cumplen |a - b| / max(a, b) <= tol  ⇔  log(max) - log(min) <= -log(1 - tol).
    Con franjas de ese ancho, cualquier par que pase el filtro de área cae en la
    misma franja o en una contigua. El margen de 0.1 % absorbe el redondeo en el
    límite exacto (franjas un poco más anchas solo añaden candidatos, nunca quitan).
    """
    if not 0 < area_tolerance < 1:
        raise ValueError(f"area_tolerance debe estar en (0, 1): {area_tolerance}")
    return -math.log1p(-area_tolerance) * 1.001


def find_cross_portal_matches(df_prepared: DataFrame,
                               area_tolerance: float = 0.10,
                               location_sim_threshold: float = 0.5,
                               max_price_ratio: float = 1.25,
                               min_match_score: float = 0.80) -> DataFrame:
    # Blocking por franja de área: antes el join solo usaba ciudad + habitaciones
    # y el filtro de área se aplicaba después, así que en bloques grandes
    # (Bogotá, 3 habitaciones) se generaban millones de pares para descartarlos.
    # Ahora la franja de área entra como clave de igualdad: "a" queda en su franja
    # y "b" se replica en su franja y las dos vecinas, de modo que cada par
    # candidato aparece exactamente una vez. El filtro de área de abajo sigue
    # siendo el que decide; el resultado es el mismo, con muchos menos pares.
    band_width = area_band_width(area_tolerance)
    # Se exige área en ambos lados — evita falsos positivos de registros
    # incompletos que recibirían un area_sim por defecto de 0.5.
    df_banded = (
        df_prepared
        .filter(F.col("area_m2").isNotNull() & (F.col("area_m2") > 0))
        .withColumn("_area_band",
                    F.floor(F.log(F.col("area_m2")) / F.lit(band_width)).cast("long"))
    )
    a = df_banded.alias("a")
    b = (
        df_banded
        .withColumn("_area_band",
                    F.explode(F.array(F.col("_area_band") - 1,
                                      F.col("_area_band"),
                                      F.col("_area_band") + 1)))
        .alias("b")
    )

    pairs = (
        a.join(b, on=[
            F.col("a.city_token") == F.col("b.city_token"),
            F.col("a.habitaciones") == F.col("b.habitaciones"),
            F.col("a._area_band") == F.col("b._area_band"),
        ], how="inner")
        .filter(F.col("a.fuente") < F.col("b.fuente"))
    )

    # Filtro de área — both non-null guaranteed by the join filter above
    pairs = pairs.filter(
        (F.abs(F.col("a.area_m2") - F.col("b.area_m2")) /
         F.greatest(F.col("a.area_m2"), F.col("b.area_m2"))) <= area_tolerance
    )

    # Filtro de baños — strict: if both present, must be close
    pairs = pairs.filter(
        F.when(
            F.col("a.banos").isNotNull() & F.col("b.banos").isNotNull(),
            F.abs(F.col("a.banos") - F.col("b.banos")) <= 1
        ).otherwise(F.lit(True))
    )

    # Filtro de precio — strict: if both present, must be within ratio
    pairs = pairs.filter(
        F.when(
            F.col("a.precio_num").isNotNull() & F.col("b.precio_num").isNotNull() &
            (F.col("a.precio_num") > 0) & (F.col("b.precio_num") > 0),
            (F.greatest(F.col("a.precio_num"), F.col("b.precio_num")) /
             F.least(F.col("a.precio_num"), F.col("b.precio_num"))) <= max_price_ratio
        ).otherwise(F.lit(True))
    )

    # Jaccard similarity
    pairs = (
        pairs
        .withColumn("tokens_intersect",
            F.size(F.array_intersect(F.col("a.location_tokens"), F.col("b.location_tokens"))))
        .withColumn("tokens_union",
            F.size(F.array_union(F.col("a.location_tokens"), F.col("b.location_tokens"))))
        .withColumn("jaccard_sim",
            F.when(F.col("tokens_union") > 0,
                   F.col("tokens_intersect") / F.col("tokens_union"))
            .otherwise(F.lit(0.0))
        )
        .filter(F.col("jaccard_sim") >= location_sim_threshold)
    )

    # Score compuesto — area_sim is always real (both non-null), price_sim
    # defaults to 0.5 only when price is missing on either side.
    pairs_final = (
        pairs
        .withColumn("area_sim",
            F.lit(1.0) - (F.abs(F.col("a.area_m2") - F.col("b.area_m2")) /
                          F.greatest(F.col("a.area_m2"), F.col("b.area_m2")))
        )
        .withColumn("price_sim",
            F.when(
                F.col("a.precio_num").isNotNull() & F.col("b.precio_num").isNotNull() &
                (F.col("a.precio_num") > 0) & (F.col("b.precio_num") > 0),
                F.lit(1.0) - (F.abs(F.col("a.precio_num") - F.col("b.precio_num")).cast("double") /
                              F.greatest(F.col("a.precio_num"), F.col("b.precio_num")).cast("double"))
            ).otherwise(F.lit(0.5))
        )
        .withColumn("match_score",
            F.col("jaccard_sim") * 0.40 +
            F.col("area_sim") * 0.35 +
            F.col("price_sim") * 0.25
        )
        .select(
            F.col("a.id_original").alias("id_a"),
            F.col("a.fuente").alias("fuente_a"),
            F.col("a.ubicacion_raw").alias("ubicacion_a"),
            F.col("a.precio_num").alias("precio_a"),
            F.col("a.area_m2").alias("area_a"),
            F.col("b.id_original").alias("id_b"),
            F.col("b.fuente").alias("fuente_b"),
            F.col("b.ubicacion_raw").alias("ubicacion_b"),
            F.col("b.precio_num").alias("precio_b"),
            F.col("b.area_m2").alias("area_b"),
            F.col("jaccard_sim"),
            F.col("area_sim"),
            F.col("price_sim"),
            F.col("match_score"),
        )
        .filter(F.col("match_score") >= min_match_score)
    )

    return pairs_final


# ─────────────────────────────────────────────────────────────────
# 4. COMPONENTES CONECTADOS (UNION-FIND EN PYTHON — serverless-safe)
# ─────────────────────────────────────────────────────────────────

class _UnionFind:
    """Lightweight Union-Find with path compression + union by rank."""
    def __init__(self):
        self.parent = {}
        self.rank = {}

    def find(self, x):
        if x not in self.parent:
            self.parent[x] = x
            self.rank[x] = 0
        while self.parent[x] != x:
            self.parent[x] = self.parent[self.parent[x]]  # path compression
            x = self.parent[x]
        return x

    def union(self, a, b):
        ra, rb = self.find(a), self.find(b)
        if ra == rb:
            return
        if self.rank[ra] < self.rank[rb]:
            ra, rb = rb, ra
        self.parent[rb] = ra
        if self.rank[ra] == self.rank[rb]:
            self.rank[ra] += 1


def assign_property_groups(df_prepared: DataFrame,
                           df_pairs: DataFrame,
                           max_group_size: int = 9) -> DataFrame:
    """Assign each record to a property group using Union-Find on matched pairs.
    
    Groups larger than max_group_size are broken apart by re-running Union-Find
    on only the top-scoring edges, keeping at most max_group_size-1 edges per
    component.
    """
    # Poda defensiva en Spark antes de collect:
    # Retener como máximo los 5 emparejamientos con mayor score por cada inmueble individual.
    # Evita que aristas y falsos positivos redundantes desborden la memoria del driver en Databricks.
    from pyspark.sql.window import Window as _W
    w_limit = _W.partitionBy("fuente_a", "id_a").orderBy(F.desc("match_score"))
    df_pruned = df_pairs.withColumn("_rank", F.row_number().over(w_limit)).filter(F.col("_rank") <= 5).drop("_rank")

    # Collect edges to driver — safe and lightweight to process in Python localmente
    edges = df_pruned.select(
        F.concat_ws("||", F.col("fuente_a"), F.col("id_a")).alias("src"),
        F.concat_ws("||", F.col("fuente_b"), F.col("id_b")).alias("dst"),
        F.col("match_score").alias("score"),
    ).collect()

    # Sort edges by score descending — highest confidence first
    edges_sorted = sorted(edges, key=lambda r: r["score"], reverse=True)

    uf = _UnionFind()
    group_sizes = {}  # root -> current size

    for row in edges_sorted:
        src, dst = row["src"], row["dst"]
        root_s = uf.find(src)
        root_d = uf.find(dst)

        if root_s == root_d:
            continue  # already connected

        size_s = group_sizes.get(root_s, 1)
        size_d = group_sizes.get(root_d, 1)

        if size_s + size_d > max_group_size:
            continue  # skip — would create oversized group

        uf.union(src, dst)
        new_root = uf.find(src)
        group_sizes[new_root] = size_s + size_d
        # Clean up old roots
        for old_root in (root_s, root_d):
            if old_root != new_root and old_root in group_sizes:
                del group_sizes[old_root]

    # Build mapping: node_id → group_label (root of its component)
    group_map = {node: uf.find(node) for node in uf.parent}
    mapping_rows = [(node, group) for node, group in group_map.items()]

    spark = df_prepared.sparkSession
    df_labels = spark.createDataFrame(mapping_rows, ["node_id", "group_label"])

    return (
        df_prepared
        .withColumn("node_id", F.concat_ws("||", F.col("fuente"), F.col("id_original")))
        .join(df_labels, "node_id", "left")
        .withColumn("property_group_id", F.coalesce(F.col("group_label"), F.col("node_id")))
        .drop("node_id", "group_label")
    )


def _latest_portal_snapshot(df_grouped: DataFrame) -> DataFrame:
    """Keep a single record per (property_group_id, fuente) to avoid mixing
    historical snapshots from the same portal when building downstream stats."""
    w_portal = Window.partitionBy("property_group_id", "fuente").orderBy(
        F.desc("fecha_extraccion"),
        F.desc("data_completeness"),
    )
    return (
        df_grouped
        .withColumn("_portal_rank", F.row_number().over(w_portal))
        .filter(F.col("_portal_rank") == 1)
        .drop("_portal_rank")
    )


# ─────────────────────────────────────────────────────────────────
# 5. SELECCIÓN DE REPRESENTANTE PARA ML
# ─────────────────────────────────────────────────────────────────

def select_ml_representative(df_grouped: DataFrame) -> DataFrame:
    df_latest = _latest_portal_snapshot(df_grouped)

    group_stats = (
        df_latest
        .groupBy("property_group_id")
        .agg(
            F.countDistinct("fuente").alias("num_portales"),
            F.collect_set("fuente").alias("portales"),
            F.expr("percentile_approx(precio_num, 0.5)").alias("precio_mediano_grupo"),
            F.min("precio_num").alias("precio_min_grupo"),
            F.max("precio_num").alias("precio_max_grupo"),
            F.round(F.stddev("precio_num"), 0).alias("precio_std_grupo"),
        )
        .withColumn(
            "dispersion_pct_grupo",
            F.when(
                F.col("precio_mediano_grupo").isNotNull() & (F.col("precio_mediano_grupo") > 0),
                F.round(
                    (F.col("precio_max_grupo") - F.col("precio_min_grupo")) /
                    F.col("precio_mediano_grupo") * 100,
                    1,
                ),
            ),
        )
    )

    df_candidates = (
        df_latest
        .join(group_stats, "property_group_id", "left")
        .withColumn(
            "precio_desviacion_grupo_pct",
            F.when(
                F.col("precio_num").isNotNull() &
                F.col("precio_mediano_grupo").isNotNull() &
                (F.col("precio_mediano_grupo") > 0),
                F.round(
                    F.abs(F.col("precio_num") - F.col("precio_mediano_grupo")) /
                    F.col("precio_mediano_grupo") * 100,
                    1,
                ),
            ).otherwise(F.lit(9999.0))
        )
    )

    w = Window.partitionBy("property_group_id").orderBy(
        F.asc("precio_desviacion_grupo_pct"),
        F.desc("data_completeness"),
        F.desc("fecha_extraccion"),
    )

    return (
        df_candidates
        .withColumn("_rank", F.row_number().over(w))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
        .withColumn("precio_original_portal", F.col("precio_num"))
        # Keep the representative's real precio_num — don't overwrite with median.
        # The median is available as precio_mediano_grupo for analysis.
    )


# ─────────────────────────────────────────────────────────────────
# 6. INTELIGENCIA DE PRECIOS CROSS-PORTAL
# ─────────────────────────────────────────────────────────────────

def build_price_intelligence(df_grouped: DataFrame):
    df_latest = _latest_portal_snapshot(df_grouped)
    df_priced = df_latest.filter(F.col("precio_num").isNotNull() & (F.col("precio_num") > 0))

    multi_portal = (
        df_priced
        .groupBy("property_group_id")
        .agg(F.countDistinct("fuente").alias("n_portales"))
        .filter(F.col("n_portales") > 1)
        .select("property_group_id")
    )

    df_multi = df_priced.join(multi_portal, "property_group_id", "inner")

    df_prices_by_portal = df_multi.select(
        "property_group_id", "fuente", "precio_num", "url", "fecha_extraccion", "data_completeness"
    )

    group_intelligence = (
        df_multi
        .groupBy("property_group_id")
        .agg(
            F.countDistinct("fuente").alias("num_portales"),
            F.collect_set("fuente").alias("portales_disponibles"),
            F.min("precio_num").alias("precio_minimo"),
            F.max("precio_num").alias("precio_maximo"),
            F.expr("percentile_approx(precio_num, 0.5)").alias("precio_mediano"),
            F.round(F.stddev("precio_num"), 0).alias("precio_stddev"),
        )
        .withColumn("ahorro_potencial", F.col("precio_maximo") - F.col("precio_minimo"))
        .withColumn("ahorro_pct",
            F.round((F.col("precio_maximo") - F.col("precio_minimo")) / F.col("precio_maximo") * 100, 1))
        .withColumn(
            "dispersion_pct",
            F.when(
                F.col("precio_mediano").isNotNull() & (F.col("precio_mediano") > 0),
                F.round(
                    (F.col("precio_maximo") - F.col("precio_minimo")) /
                    F.col("precio_mediano") * 100,
                    1,
                ),
            ),
        )
        .withColumn(
            "confianza_oportunidad",
            F.when((F.col("num_portales") >= 3) & (F.col("dispersion_pct") <= 15), F.lit("alta"))
             .when((F.col("num_portales") >= 2) & (F.col("dispersion_pct") <= 25), F.lit("media"))
             .otherwise(F.lit("baja"))
        )
    )

    w_min = Window.partitionBy("property_group_id").orderBy(F.asc("precio_num"))
    w_max = Window.partitionBy("property_group_id").orderBy(F.desc("precio_num"))

    portal_cheapest = (
        df_multi.withColumn("_r", F.row_number().over(w_min)).filter(F.col("_r") == 1)
        .select("property_group_id",
                F.col("fuente").alias("portal_mas_barato"),
                F.col("url").alias("url_mas_barato"),
                F.col("precio_num").alias("precio_portal_barato"))
    )

    portal_expensive = (
        df_multi.withColumn("_r", F.row_number().over(w_max)).filter(F.col("_r") == 1)
        .select("property_group_id",
                F.col("fuente").alias("portal_mas_caro"),
                F.col("url").alias("url_mas_caro"),
                F.col("precio_num").alias("precio_portal_caro"))
    )

    w_best = Window.partitionBy("property_group_id").orderBy(
        F.desc("data_completeness"), F.desc("fecha_extraccion")
    )
    representative_info = (
        df_latest.join(multi_portal, "property_group_id", "inner")
        .withColumn("_r", F.row_number().over(w_best)).filter(F.col("_r") == 1)
        .select("property_group_id",
                F.col("titulo").alias("titulo_inmueble"),
                "ubicacion_raw", "ubicacion_norm", "city_token", "market_token",
                "area_m2", "habitaciones", "banos",
                "garajes", "tipo_inmueble", "estado_inmueble")
    )

    df_intelligence = (
        group_intelligence
        .join(portal_cheapest, "property_group_id", "left")
        .join(portal_expensive, "property_group_id", "left")
        .join(representative_info, "property_group_id", "left")
        .orderBy(F.desc("ahorro_potencial"))
    )

    df_detail = (
        df_prices_by_portal
        .select("property_group_id", "fuente", "precio_num", "url", "fecha_extraccion", "data_completeness")
        .orderBy("property_group_id", "precio_num")
    )

    return df_intelligence, df_detail


# ─────────────────────────────────────────────────────────────────
# 7. ORQUESTADOR PRINCIPAL
# ─────────────────────────────────────────────────────────────────

def run_cross_portal_dedup(df_silver: DataFrame,
                           area_tolerance: float = 0.10,
                           location_sim_threshold: float = 0.50,
                           max_price_ratio: float = 1.25,
                           min_match_score: float = 0.80,
                           max_group_size: int = 9):
    print("=" * 65)
    print("  DEDUP CROSS-PORTAL — Inicio")
    print("=" * 65)

    print("\n[1/5] Preparando datos para matching...")
    df_prepared = prepare_for_matching(df_silver)
    total_records = df_prepared.count()
    total_portals = df_prepared.select("fuente").distinct().count()
    print(f"      → {total_records:,} registros de {total_portals} portales")

    print("\n[2/5] Buscando matches cross-portal...")
    df_pairs = find_cross_portal_matches(
        df_prepared,
        area_tolerance=area_tolerance,
        location_sim_threshold=location_sim_threshold,
        max_price_ratio=max_price_ratio,
        min_match_score=min_match_score,
    )
    df_pairs = _safe_cache(df_pairs)
    total_pairs = df_pairs.count()
    print(f"      → {total_pairs:,} pares identificados")

    print("\n[3/5] Asignando grupos (componentes conectados)...")
    df_grouped = assign_property_groups(df_prepared, df_pairs, max_group_size=max_group_size)
    df_grouped = _safe_cache(df_grouped)
    n_groups = df_grouped.select("property_group_id").distinct().count()
    n_multi = (
        df_grouped.groupBy("property_group_id")
        .agg(F.countDistinct("fuente").alias("n"))
        .filter(F.col("n") > 1)
        .count()
    )
    print(f"      → {n_groups:,} inmuebles únicos ({n_multi:,} en múltiples portales)")
    print(f"      → Reducción: {total_records:,} → {n_groups:,} "
          f"({(1 - n_groups/max(total_records,1))*100:.1f}% duplicados)")

    print("\n[4/5] Seleccionando representantes para ML...")
    df_ml_clean = select_ml_representative(df_grouped)
    ml_count = df_ml_clean.count()
    print(f"      → {ml_count:,} registros limpios para entrenamiento")

    print("\n[5/5] Generando inteligencia de precios cross-portal...")
    df_intelligence, df_price_detail = build_price_intelligence(df_grouped)
    intel_count = df_intelligence.count()

    if intel_count > 0:
        avg_savings = df_intelligence.agg(
            F.avg("ahorro_potencial").alias("avg"),
            F.max("ahorro_potencial").alias("max"),
        ).first()
        print(f"      → {intel_count:,} inmuebles con precio en múltiples portales")
        print(f"      → Ahorro promedio: ${avg_savings['avg']:,.0f} COP")
        print(f"      → Ahorro máximo:   ${avg_savings['max']:,.0f} COP")
    else:
        print("      → No se encontraron inmuebles en múltiples portales")

    stats = {
        "total_records_input": total_records,
        "total_portals": total_portals,
        "total_pairs_matched": total_pairs,
        "unique_properties": n_groups,
        "multi_portal_properties": n_multi,
        "ml_clean_records": ml_count,
        "dedup_reduction_pct": round((1 - n_groups / max(total_records, 1)) * 100, 1),
        "price_intelligence_count": intel_count,
    }

    print("\n" + "=" * 65)
    print("  DEDUP CROSS-PORTAL — Completo ✓")
    print("=" * 65)

    return {
        "df_ml_clean": df_ml_clean,
        "df_intelligence": df_intelligence,
        "df_price_detail": df_price_detail,
        "df_pairs": df_pairs,
        "df_grouped": df_grouped,
        "stats": stats,
    }
