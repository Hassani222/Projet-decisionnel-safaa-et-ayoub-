"""Transformations Spark PURES (DataFrame -> DataFrame), partagées par la couche batch et la couche speed.

C'est la réponse au risque principal de Lambda : ne pas écrire la logique métier deux fois.
Le chemin batch (fichiers) et le chemin speed (Kafka) appellent exactement ces fonctions.
Elles ne dépendent ni de Delta ni de Kafka : on peut les tester avec un Spark local simple.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

# --------------------------------------------------------------------------- schémas JSON Kafka
STATUS_JSON = StructType(
    [
        StructField("station_id", StringType()),
        StructField("num_bikes_available", LongType()),
        StructField("num_ebikes_available", LongType()),
        StructField("num_bikes_disabled", LongType()),
        StructField("num_docks_available", LongType()),
        StructField("num_docks_disabled", LongType()),
        # Drapeaux lus en texte : selon le flux ce sont 0/1 ou true/false (voir _flag).
        StructField("is_installed", StringType()),
        StructField("is_renting", StringType()),
        StructField("is_returning", StringType()),
        StructField("last_reported", LongType()),
        StructField("feed_last_updated", LongType()),
        StructField("polled_at", LongType()),
        StructField("source", StringType()),
    ]
)
INFO_JSON = StructType(
    [
        StructField("station_id", StringType()),
        StructField("short_name", StringType()),
        StructField("name", StringType()),
        StructField("lat", DoubleType()),
        StructField("lon", DoubleType()),
        StructField("capacity", LongType()),
        StructField("region_id", StringType()),
        StructField("polled_at", LongType()),
        StructField("source", StringType()),
    ]
)
WEATHER_JSON = StructType(
    [
        StructField("observed_at", LongType()),
        StructField("temperature_c", DoubleType()),
        StructField("precipitation_mm", DoubleType()),
        StructField("wind_kmh", DoubleType()),
        StructField("polled_at", LongType()),
        StructField("source", StringType()),
    ]
)

_KAFKA_META = ["topic", "partition", "offset", "kafka_ts", "ingestion_ts"]


def _flag(col: str):
    c = F.lower(F.col(col))
    return F.when(c.isin("1", "true"), F.lit(1)).when(c.isin("0", "false"), F.lit(0)).cast("int")


def _unwrap_connect(col: str = "value"):
    """Kafka Connect (HTTP Source Castorm) publie une enveloppe {"key":..,"value":"<json échappé>","timestamp":..}
    alors que le collecteur Python publie directement l'objet. On accepte les deux formats : si l'enveloppe est
    présente on en extrait le champ "value", sinon on garde le message tel quel (un JSON illisible reste illisible)."""
    return F.coalesce(F.get_json_object(col, "$.value"), F.col(col))


def _parse(raw: DataFrame, schema: StructType) -> DataFrame:
    payload = _unwrap_connect("value")
    return raw.select(*_KAFKA_META, F.col("value").alias("raw_value"), F.from_json(payload, schema).alias("j")).select(
        *_KAFKA_META, "raw_value", "j.*"
    )


# --------------------------------------------------------------------------- station_status
def parse_status(raw: DataFrame) -> DataFrame:
    """Bronze Kafka (texte JSON) -> colonnes typées. Un JSON illisible donne des colonnes nulles (donc rejeté)."""
    p = _parse(raw, STATUS_JSON)
    for c in ("is_installed", "is_renting", "is_returning"):
        p = p.withColumn(c, _flag(c))
    # event_ts = instant d'OBSERVATION de l'état (une ligne par relevé, même si la station n'a pas changé).
    #  - collecteur / simulateur : feed_last_updated (horodatage du flux interrogé) ;
    #  - Kafka Connect : l'objet station brut n'a pas d'heure de relevé ; Castorm horodate le message Kafka à l'instant
    #    de l'interrogation (kafka_ts). Les messages produits avant le 19/12/2026 portent un kafka_ts faux (1970 :
    #    last_reported lu comme des millisecondes) : repli sur l'heure d'ingestion Bronze.
    #    Surtout pas last_reported : c'est l'heure du dernier CHANGEMENT ; une station stable aurait des trous
    #    dans l'historique et serait exclue des features (retards de 5 à 60 min).
    kafka_ts_ok = F.when(F.col("kafka_ts") >= F.lit("2020-01-01").cast("timestamp"), F.col("kafka_ts"))
    return p.withColumn(
        "event_ts",
        F.coalesce(
            F.col("feed_last_updated").cast("timestamp"), F.col("polled_at").cast("timestamp"),
            kafka_ts_ok, F.col("ingestion_ts"),
        ),
    )


def to_silver_status(valid: DataFrame) -> DataFrame:
    """Colonnes retenues en Silver (minimisation) + clé de partition."""
    return (
        valid.select(
            "station_id",
            "event_ts",
            F.col("num_bikes_available").cast("int").alias("bikes"),
            F.coalesce("num_ebikes_available", F.lit(0)).cast("int").alias("ebikes"),
            F.col("num_docks_available").cast("int").alias("docks"),
            F.col("num_bikes_disabled").cast("int").alias("bikes_disabled"),
            F.col("num_docks_disabled").cast("int").alias("docks_disabled"),
            "is_installed",
            "is_renting",
            "is_returning",
            "source",
            "ingestion_ts",
        )
        .withColumn("event_date", F.to_date("event_ts"))
        .dropDuplicates(["station_id", "event_ts"])
    )


def aggregate_status_hourly(status: DataFrame) -> DataFrame:
    """Agrégat horaire par station (couche speed -> Gold)."""
    return (
        status.withColumn("hour_ts", F.date_trunc("hour", "event_ts"))
        .groupBy("station_id", "hour_ts")
        .agg(
            F.count("*").alias("n_obs"),
            F.avg("bikes").alias("avg_bikes"),
            F.min("bikes").alias("min_bikes"),
            F.max("bikes").alias("max_bikes"),
            F.min_by("bikes", "event_ts").alias("bikes_first"),
            F.max_by("bikes", "event_ts").alias("bikes_last"),
            F.avg((F.col("bikes") == 0).cast("double")).alias("pct_empty"),
            F.avg((F.col("docks") == 0).cast("double")).alias("pct_full"),
        )
        .withColumn("net_flow_speed", (F.col("bikes_last") - F.col("bikes_first")).cast("double"))
    )


# --------------------------------------------------------------------------- station_information
def parse_info(raw: DataFrame) -> DataFrame:
    # Kafka Connect ne fournit pas polled_at : repli sur le jour d'ingestion (une version de fiche par station et par jour).
    return _parse(raw, INFO_JSON).withColumn(
        "updated_ts", F.coalesce(F.col("polled_at").cast("timestamp"), F.date_trunc("day", F.col("ingestion_ts")))
    )


def to_silver_info(valid: DataFrame) -> DataFrame:
    return valid.select(
        "station_id", "short_name", "name", "lat", "lon", "capacity", "region_id", "updated_ts", "source"
    ).dropDuplicates(["station_id", "updated_ts"])


# --------------------------------------------------------------------------- météo
def parse_weather(raw: DataFrame) -> DataFrame:
    return _parse(raw, WEATHER_JSON).withColumn("observed_ts", F.col("observed_at").cast("timestamp"))


def to_silver_weather_obs(valid: DataFrame) -> DataFrame:
    return valid.select("observed_ts", "temperature_c", "precipitation_mm", "wind_kmh", "source").dropDuplicates(
        ["observed_ts"]
    )


def weather_hourly(obs: DataFrame) -> DataFrame:
    """Observations météo -> moyenne horaire (hour_ts, temp_c, precip_mm, wind_kmh)."""
    return (
        obs.withColumn("hour_ts", F.date_trunc("hour", "observed_ts"))
        .groupBy("hour_ts")
        .agg(
            F.avg("temperature_c").alias("temp_c"),
            F.avg("precipitation_mm").alias("precip_mm"),
            F.avg("wind_kmh").alias("wind_kmh"),
            F.first("source").alias("source"),
        )
    )


def weather_csv_to_obs(raw: DataFrame) -> DataFrame:
    """CSV Open-Meteo (time, temperature_2m, precipitation, wind_speed_10m) -> format commun d'observation."""
    return raw.select(
        F.to_timestamp("time").alias("observed_ts"),
        F.col("temperature_2m").cast("double").alias("temperature_c"),
        F.col("precipitation").cast("double").alias("precipitation_mm"),
        F.col("wind_speed_10m").cast("double").alias("wind_kmh"),
        F.lit("batch").alias("source"),
    )


# --------------------------------------------------------------------------- trajets (batch)
TRIP_REQUIRED = ["ride_id", "started_at", "ended_at", "start_station_id", "end_station_id"]


def _blank_to_null(col: str):
    c = F.trim(F.col(col))
    return F.when(c == "", F.lit(None)).otherwise(c)


def parse_trips(raw: DataFrame) -> DataFrame:
    """CSV Citi Bike (tout en texte) -> types corrects. Lève une erreur claire si une colonne attendue manque."""
    missing = [c for c in TRIP_REQUIRED if c not in raw.columns]
    if missing:
        raise ValueError(f"Colonnes manquantes dans le CSV des trajets : {missing}. Colonnes trouvées : {raw.columns}")
    started, ended = F.to_timestamp("started_at"), F.to_timestamp("ended_at")
    return raw.select(
        _blank_to_null("ride_id").alias("ride_id"),
        (F.col("rideable_type") if "rideable_type" in raw.columns else F.lit(None).cast("string")).alias("rideable_type"),
        started.alias("started_at"),
        ended.alias("ended_at"),
        _blank_to_null("start_station_id").alias("start_station_id"),
        _blank_to_null("end_station_id").alias("end_station_id"),
        (F.col("member_casual") if "member_casual" in raw.columns else F.lit(None).cast("string")).alias("member_casual"),
        (ended.cast("long") - started.cast("long")).alias("duration_s"),
    ).withColumn("started_date", F.to_date("started_at"))


def hourly_flows(trips: DataFrame) -> DataFrame:
    """Départs, arrivées et solde net par station (identifiant des trajets = short_name) et par heure."""
    dep = (
        trips.where(F.col("start_station_id").isNotNull())
        .groupBy(F.col("start_station_id").alias("short_name"), F.date_trunc("hour", "started_at").alias("hour_ts"))
        .agg(F.count("*").alias("departures"))
    )
    arr = (
        trips.where(F.col("end_station_id").isNotNull())
        .groupBy(F.col("end_station_id").alias("short_name"), F.date_trunc("hour", "ended_at").alias("hour_ts"))
        .agg(F.count("*").alias("arrivals"))
    )
    return (
        dep.join(arr, ["short_name", "hour_ts"], "full_outer")
        .fillna(0, subset=["departures", "arrivals"])
        .withColumn("net_flow_batch", (F.col("arrivals") - F.col("departures")).cast("double"))
    )


def flow_profile(flows: DataFrame) -> DataFrame:
    """Profil moyen par station x jour de semaine x heure (feature ML : demande historique)."""
    return (
        flows.withColumn("dow", F.dayofweek("hour_ts"))
        .withColumn("hour", F.hour("hour_ts"))
        .groupBy("short_name", "dow", "hour")
        .agg(
            F.avg("departures").alias("hist_departures"),
            F.avg("arrivals").alias("hist_arrivals"),
            F.avg("net_flow_batch").alias("hist_net_flow"),
            F.count("*").alias("n_days"),
        )
    )


# --------------------------------------------------------------------------- réconciliation Lambda
def reconcile(batch_hour: DataFrame, speed_hour: DataFrame) -> DataFrame:
    """Fusion des deux chemins dans la couche de service (Gold).

    Règles :
      * clé = (station_id, hour_ts), jointure externe complète ;
      * source_layer = 'batch' | 'speed' | 'both' ;
      * net_flow = flux issu des trajets (batch, fait foi) sinon variation observée du stock (speed) ;
      * les disponibilités (avg_bikes, pct_empty...) ne viennent que du chemin speed (les trajets ne les contiennent pas).
    """
    j = batch_hour.join(speed_hour, ["station_id", "hour_ts"], "full_outer")
    has_b, has_s = F.col("departures").isNotNull(), F.col("n_obs").isNotNull()
    return j.withColumn(
        "source_layer", F.when(has_b & has_s, "both").when(has_b, "batch").otherwise("speed")
    ).withColumn("net_flow", F.coalesce("net_flow_batch", "net_flow_speed"))


def build_cube(recon: DataFrame, dim_station: DataFrame, weather: DataFrame) -> DataFrame:
    """Cube analytique : station x heure x météo x quartier."""
    dim = dim_station.select("station_id", "name", "neighborhood", "region_id", "capacity", "lat", "lon")
    w = weather.select("hour_ts", "temp_c", "precip_mm", "wind_kmh")
    return (
        recon.join(dim, "station_id", "left")
        .join(w, "hour_ts", "left")
        .withColumn("hour_of_day", F.hour("hour_ts"))
        .withColumn("dow", F.dayofweek("hour_ts"))
        .withColumn("event_date", F.to_date("hour_ts"))
    )


def reconciliation_report(cube: DataFrame) -> DataFrame:
    """Mesure de cohérence batch / speed sur les heures présentes dans les deux chemins."""
    both = cube.where(F.col("source_layer") == "both")
    return both.agg(
        F.count("*").alias("hours_in_both"),
        F.corr("net_flow_batch", "net_flow_speed").alias("corr_net_flow"),
        F.avg(F.abs(F.col("net_flow_batch") - F.col("net_flow_speed"))).alias("mae_net_flow"),
    ).withColumn("run_ts", F.current_timestamp())
