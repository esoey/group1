"""Some docstring about document"""
#region Imports
import os
os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-17-openjdk-amd64"
import sys

import logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

try:
    from src.spark_config import initialize_spark
    from pyspark.sql import DataFrame
    from pyspark.sql.functions import (
        col, lit, isnan, expr, when, count, sum as spark_sum, avg,
        min as spark_min, max as spark_max, to_timestamp, to_date,
        concat, coalesce, input_file_name, regexp_extract, current_timestamp
    )
    from pyspark.errors import AnalysisException

except ImportError as e:
    logger.error(f"PySpark import failed: {e}")
    logger.error("Please install PySpark: pip install pyspark")
    sys.exit(1)

try:
    import meteostat as ms
    logging.getLogger("meteostat").setLevel(logging.WARNING)
except ImportError as e:
    logger.error(f"Meteostat weather data import failed: {e}")
    logger.error("Please install Meteostat: pip install meteostat")
    sys.exit(1)
try:
    import pandas as pd
except ImportError as e:
    logger.error(f"Pandas import failed: {e}")
    logger.error("Please install Pandas: pip install pandas")
    sys.exit(1)

from pathlib import Path
from datetime import datetime, timedelta

from src.helper_functions import get_coordinates, get_paths, get_schema
#endregion

PROJECT_ROOT = Path(__file__).resolve().parent

class Pipeline:
    def __init__(self, data_dir: str = None, shared_dir: str = None):
        """Initialize the pipeline with output directories."""
        if data_dir is None:
            temp_dir = get_paths()
        else:
            temp_dir = get_paths(data_dir)

        if shared_dir is None:
            shared_dir = PROJECT_ROOT

        self.competitions_dir = temp_dir["COMPETITIONS"]
        self.matches_dir = temp_dir["MATCHES"]
        self.events_dir = temp_dir["EVENTS"]
        self.bronze_dir = f"{shared_dir}/data/bronze"
        self.silver_dir = f"{shared_dir}/data/silver"
        self.gold_dir = f"{shared_dir}/data/gold"


    def create_spark_session(self):
        """Create and configure the Spark session, or reuse the existing one."""
        if getattr(self, "spark", None) is not None:
            return self.spark

        logger.info("Creating Spark session...")
        self.spark = initialize_spark()
        self.spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

        return self.spark


    def stop_spark_session(self):
        """Stop the Spark session."""
        if getattr(self, "spark", None) is not None:
            self.spark.stop()
            self.spark = None

    #region Bronze Layer
    def ingest_data(self, category: str):
        """a"""
        logger.info(f"Fetching data for {category}.")

        schema = get_schema(category)
        match category:
            case "competitions":
                df = self.spark.read.schema(schema).json(self.competitions_dir, multiLine=True, recursiveFileLookup=True)
            case "matches":
                df = self.spark.read.schema(schema).json(self.matches_dir, multiLine=True, recursiveFileLookup=True)
            case "events":
                df = self.spark.read.schema(schema).json(self.events_dir, multiLine=True, recursiveFileLookup=True)
                df = df.withColumn("match_id", regexp_extract(input_file_name(), r"/(\d+)\.json$", 1).cast("long"))
            case _:
                raise ValueError(f"Unknown category: {category}")

        df = df.withColumn("ingest_date", to_date(current_timestamp()))
        df = df.withColumn("ingest_time", current_timestamp())

        logger.info(f"Dataframe successfully created.")
        return df


    def load_weather_cache(self):
        """Load weather dataframe and creates a cache that looks up weather based on match id."""
        try:
            cached = self.load_parquet("weather")
        except AnalysisException:
            logger.info("Weather cache is empty.")
            return {}

       # preserve UTC timestamps when converting to Pandas
        cached_pdf = cached.withColumn("time", col("time").cast("long")).toPandas()
        cached_pdf["time"] = pd.to_datetime(cached_pdf["time"], unit="s", utc=True)

        logger.info(f"Loaded cached weather for {cached_pdf['match_id'].nunique()} matches.")
        return {match_id: group for match_id, group in cached_pdf.groupby("match_id")}



    def fetch_weather_data(self, match_df: DataFrame) -> DataFrame:
        """
        Fetches weather data from the nearest weather station for the different stadiums.

        Args:
            match_df (DataFrame): Statsbomb dataframe containing matches

        Returns:
            (Dataframe): Returns the weather DataFrame.
        """
        logger.info("Fetching weather data from Meteostat API.")
        distinct_df = match_df.select(col("match_id"), col("stadium.name").alias("stadium"), col("stadium.country.name").alias("country"), col("match_date"))

        weather = []
        station_cache = {}
        weather_cache = self.load_weather_cache()
        cached_hits = 0
        lookup_misses = 0

        for row in distinct_df.collect():
            if weather_cache is not None:
                hit = weather_cache.get(row["match_id"])
                if hit is not None:
                    weather.append(hit)
                    cached_hits += 1
                    continue

            try:
                coordinates = get_coordinates(row["stadium"], row["country"])
            except KeyError as e:
                lookup_misses += 1
                continue
            if coordinates is None:
                continue

            lat, long = coordinates

            # cache nearby weather stations for each location
            if coordinates not in station_cache:
                POINT = ms.Point(lat, long)
                station_cache[coordinates] = ms.stations.nearby(POINT, limit=3)

            stations = station_cache[coordinates]

            if stations.empty:
                logger.warning(f"No weather station found for {row['stadium']} in {row['country']}.")
                continue

            match_date = datetime.strptime(row["match_date"], "%Y-%m-%d")
            start = match_date + timedelta(hours=0)
            end = match_date + timedelta(hours=24)

            # try nearby weather stations until data is found
            w = None

            for station in stations.index:
                w = ms.hourly(station, start, end).fetch()

                if w is not None and not w.empty:
                    break

            if w is None or w.empty:
                logger.info(f"No weather data found between {start} and {end}.")
                continue

            w["match_id"] = row["match_id"]
            w = w.reset_index()
            w["time"] = pd.to_datetime(w["time"], utc=True)
            weather.append(w)

        logger.info(f"Total number of missed hits for both cache and Geocoding: {lookup_misses}")
        weather = pd.concat(weather, ignore_index=True)

        # conversion of unsigned integers to Spark-compatible data types
        for column in weather.select_dtypes(include=["unsignedinteger"]).columns:
            weather[column] = weather[column].astype("Float64")

        weather_df = self.spark.createDataFrame(weather)
        weather_df = weather_df.withColumn("ingest_date", to_date(current_timestamp()))
        weather_df = weather_df.withColumn("ingest_time", current_timestamp())

        logger.info(f"Finished fetching weather data. \n - Created DataFrame with size {weather_df.count()}. Number of hits in cache: {cached_hits}.")
        return weather_df


    def save_compressed_data(self, df: DataFrame, category: str):
        """Saves dataframe to parquet with the right path."""
        logger.info(f"Creating Parquet files for {category}.")

        match category:
            case "competitions":
                df.write.mode("overwrite").parquet(f"{self.bronze_dir}/statsbomb/competitions", partitionBy="ingest_date")
            case "matches":
                df.write.mode("overwrite").parquet(f"{self.bronze_dir}/statsbomb/matches", partitionBy="ingest_date")
            case "events":
                df.write.mode("overwrite").parquet(f"{self.bronze_dir}/statsbomb/events", partitionBy="ingest_date")
            case "weather":
                df.write.mode("overwrite").parquet(f"{self.bronze_dir}/meteostat")
            case "quarantine":
                df.write.mode("overwrite").parquet(f"{self.bronze_dir}/quarantine")

        logger.info(f"Successfully created Parquet-files for {category} for bronze layer.")
    #endregion

    #region Silver Layer
    def load_parquet(self, category: str):
        """Loading parquet data."""
        logger.info(f"Loading Bronze data for {category}.")

        if category == "weather":
            df = self.spark.read.parquet(f"{self.bronze_dir}/meteostat")
        else:
            df = self.spark.read.parquet(f"{self.bronze_dir}/statsbomb/{category}")
            latest_ingest_date = df.agg(spark_max("ingest_date")).first()[0]
            df = df.filter(col("ingest_date") == latest_ingest_date)

        return df


    def validate_matches(self, matches_df: DataFrame):
        """Validating of match records, indentifying of duplicated match ids
          and assessment of data quality before cleaning."""
        logger.info("Validating La Liga matches.")

        # validation rules
        invalid_match = (
            col("match_id").isNull() |
            col("kick_off").isNull() |
            col("stadium.name").isNull() |
            col("season.season_name").isNull() |
            to_date(col("match_date")).isNull() |
            col("home_score").isNull() |
            col("away_score").isNull() |
            (col("home_score") < 0) |
            (col("away_score") < 0)
        )

        duplicate_match_ids = (matches_df.groupBy("match_id").count().filter(col("count") > 1).select("match_id"))

        # data quality before cleaning
        logger.info(f"Matches before cleaning: {matches_df.count()}")
        logger.info(f"Unique matches before cleaning: {matches_df.select('match_id').distinct().count()}")
        logger.info(f"Duplicate match ids: {duplicate_match_ids.count()}")
        logger.info(f"Invalid matches: {matches_df.filter(invalid_match).count()}")

        return invalid_match, duplicate_match_ids


    def quarantine_matches(self, matches_df: DataFrame, invalid_match, duplicate_match_ids: DataFrame):
        """Separation of valid matches from invalid and duplicate matches."""
        logger.info("Quarantining invalid and duplicate matches.")

        # separation of invalid and valid matches
        quarantine_matches = matches_df.filter(invalid_match)
        valid_matches = matches_df.filter(~invalid_match)

        # quarantine the duplicate matches
        duplicate_matches = valid_matches.join(
            duplicate_match_ids,
            on="match_id",
            how="inner"
        )

        quarantine_matches = quarantine_matches.unionByName(duplicate_matches)

        valid_matches = valid_matches.join(
            duplicate_match_ids,
            on="match_id",
            how="left_anti"
        )

        # data quality after cleaning
        logger.info(f"Invalid matches after cleaning: {valid_matches.filter(invalid_match).count()}")
        logger.info(f"Quarantined matches: {quarantine_matches.count()}")
        logger.info(f"Valid matches: {valid_matches.count()}")

        return valid_matches, quarantine_matches


    def transform_matches(self, valid_matches: DataFrame):
        """Selection of relevant match attributes."""
        logger.info("Transforming La Liga matches.")

        silver_matches = valid_matches.select(
            col("match_id"),
            col("kick_off"),
            col("stadium.name").alias("stadium"),
            col("home_team.home_team_name").alias("home_team"),
            col("away_team.away_team_name").alias("away_team"),
            col("home_team.home_team_id").alias("home_team_id"),
            col("away_team.away_team_id").alias("away_team_id"),
            col("home_score"),
            col("away_score"),
            col("season.season_name").alias("season"),
            to_date("match_date").alias("match_date")
        )

        # data quality after cleaning
        logger.info(f"Matches after cleaning: {silver_matches.count()}")
        logger.info(f"Unique matches after cleaning: {silver_matches.select('match_id').distinct().count()}")
        logger.info(f"Duplicate match ids after cleaning: {silver_matches.groupBy('match_id').count().filter(col('count') > 1).count()}")

        return silver_matches


    def validate_events(self, laliga_events: DataFrame):
        """Validation of event records, indetifying of duplicate event ids
        and data quality assessment before cleaning."""
        logger.info("Validating La Liga events.")

        # validation rules
        invalid_event = (
            col("id").isNull() |
            col("match_id").isNull() |
            col("type.name").isNull() |
            (
                (col("type.name") == "Pass") & col("pass").isNull()
            )
        )

        duplicate_event_ids = (laliga_events.groupBy("id").count().filter(col("count") > 1).select("id"))

        # data quality before cleaning
        logger.info(f"Events before cleaning: {laliga_events.count()}")
        logger.info(f"Unique events before cleaning: {laliga_events.select('id').distinct().count()}")
        logger.info(f"Duplicate event ids: {duplicate_event_ids.count()}")
        logger.info(f"Invalid events: {laliga_events.filter(invalid_event).count()}")

        return invalid_event, duplicate_event_ids


    def quarantine_events(self, laliga_events: DataFrame, invalid_event, duplicate_event_ids: DataFrame, silver_matches: DataFrame):
        """Separation of valid events from invalid, duplicates and orphan events."""
        logger.info("Quarantining invalid, duplicate and orphan events.")

        # separation of invalid and valid events
        quarantine_events = laliga_events.filter(invalid_event)
        valid_events = laliga_events.filter(~invalid_event)

        # quarantine the duplicate events
        duplicate_events = valid_events.join(
            duplicate_event_ids,
            on="id",
            how="inner"
        )

        quarantine_events = quarantine_events.unionByName(duplicate_events)

        valid_events = valid_events.join(
            duplicate_event_ids,
            on="id",
            how="left_anti"
        )

        # events without a valid match
        orphan_events = valid_events.join(
            silver_matches.select("match_id"),
            on="match_id",
            how="left_anti"
        )

        quarantine_events = quarantine_events.unionByName(orphan_events)

        valid_events = valid_events.join(
            silver_matches.select("match_id"),
            on="match_id",
            how="left_semi"
        )

        # data quality after cleaning
        logger.info(f"Invalid events after cleaning: {valid_events.filter(invalid_event).count()}")
        logger.info(f"Quarantined events: {quarantine_events.count()}")
        logger.info(f"Valid events: {valid_events.count()}")

        return valid_events, quarantine_events


    def transform_events(self, valid_events: DataFrame):
        """Selection of relevant event attributes and data quality after cleaning."""
        logger.info("Transforming La Liga events.")

        silver_events = valid_events.select(
            col("match_id"),
            col("id").alias("event_id"),
            col("type.name").alias("event_type"),
            col("pass"),
            col("team.name").alias("team"),
            col("player.name").alias("player"),
            col("shot"),
            col("foul_committed")
        )

        # Data quality after cleaning
        logger.info(f"Events after cleaning: {silver_events.count()}")
        logger.info(f"Unique events after cleaning: {silver_events.select('event_id').distinct().count()}")
        logger.info(f"Duplicate event ids after cleaning: {silver_events.groupBy('event_id').count().filter(col('count') > 1).count()}")

        return silver_events


    def validate_weather(self, laliga_weather: DataFrame):
        """Define validation rules, identify duplicate weather keys and assessment of data quality before cleaning."""
        logger.info("Validating La Liga weather data.")

        weather_columns = ["temp", "rhum", "prcp", "wspd"]

        # validation rules
        invalid_temp = ~col("temp").between(-50, 60) & ~isnan(col("temp"))
        invalid_rhum = ~col("rhum").between(0, 100) & ~isnan(col("rhum"))
        invalid_prcp = col("prcp") < 0
        invalid_wspd = col("wspd") < 0

        invalid_weather = (
            col("match_id").isNull() |
            col("time").isNull() |
            invalid_temp |
            invalid_rhum |
            invalid_prcp |
            invalid_wspd
        )

        invalid_weather = coalesce(invalid_weather, lit(False))

        # checking for duplicates
        duplicate_weather = (
            laliga_weather.groupBy("match_id", "time")
            .count()
            .filter(col("count") > 1)
        )

        # data quality before cleaning
        logger.info(f"Weather observations (before cleaning): {laliga_weather.count()}")
        logger.info(f"Matches with weather (before cleaning): {laliga_weather.select('match_id').distinct().count()}")
        logger.info(f"Invalid weather observations (before cleaning): {laliga_weather.filter(invalid_weather).count()}")
        logger.info(f"Duplicate weather keys (before cleaning): {duplicate_weather.count()}")

        for column in weather_columns:
            missing = laliga_weather.filter(col(column).isNull() | isnan(col(column))).count()
            logger.info(f"Missing values in {column}: {missing}")

        return invalid_weather, duplicate_weather


    def quarantine_weather(self, laliga_weather: DataFrame, invalid_weather, duplicate_weather: DataFrame, silver_matches: DataFrame):
        """Separation of valid weather observations from invalid, duplicates and orphan observations."""
        logger.info("Quarantining invalid, duplicate and orphaned weather observations.")

        # separation of invalid and valid observations
        quarantine_weather = laliga_weather.filter(invalid_weather)
        valid_weather = laliga_weather.filter(~invalid_weather)

        # quarantine the duplicate observations
        duplicate_observations = valid_weather.join(
            duplicate_weather,
            on=["match_id", "time"],
            how="left_semi"
        )

        quarantine_weather = quarantine_weather.unionByName(duplicate_observations)

        valid_weather = valid_weather.join(
            duplicate_weather,
            on=["match_id", "time"],
            how="left_anti"
        )

        # quarantine the observations without a valid match
        orphan_weather = valid_weather.join(
            silver_matches.select("match_id"),
            on="match_id",
            how="left_anti"
        )

        quarantine_weather = quarantine_weather.unionByName(orphan_weather)

        valid_weather = valid_weather.join(
            silver_matches.select("match_id"),
            on="match_id",
            how="left_semi"
        )

        # data quality after cleaning
        logger.info(f"Invalid weather observations (after cleaning): {valid_weather.filter(invalid_weather).count()}")
        logger.info(f"Quarantined weather observations: {quarantine_weather.count()}")
        logger.info(f"Valid weather observations: {valid_weather.count()}")

        return valid_weather, quarantine_weather


    def transform_weather(self, valid_weather: DataFrame, silver_matches: DataFrame):
        """Aggregate hourly weather observations at the match level.
        Calculateions of average temperature, wind speed and humidity within
        two hours after kickoff, as well as total precepitation within two
        hours before and after kickoff.
        """
        logger.info("Transforming weather data.")

        weather_columns = ["temp", "rhum", "prcp", "wspd"]

        # convert NaN to NULL
        clean_weather = valid_weather.replace(float("nan"), None, subset=weather_columns)

        # combining match date and kick-off into a timestamp
        match_times = silver_matches.select("match_id", to_timestamp(concat(col("match_date"), lit(" "), col("kick_off"))).alias("kickoff_time"))

        # join weather observations with match times
        weather_with_kickoff = clean_weather.join(
            match_times,
            on="match_id",
            how="inner"
        )

        # define time intervals
        during_match = ((col("time") >= col("kickoff_time")) & (col("time") <= col("kickoff_time") + expr("INTERVAL 2 HOURS")))

        rain_window = ((col("time") >= col("kickoff_time") - expr("INTERVAL 2 HOURS")) & (col("time") <= col("kickoff_time") + expr("INTERVAL 2 HOURS")))

        # aggregation of weather observations per match
        silver_weather = weather_with_kickoff.filter(rain_window).groupBy("match_id").agg(
            avg(when(during_match, col("temp"))).alias("avg_temp"),
            avg(when(during_match, col("rhum"))).alias("avg_rel_humidity"),
            avg(when(during_match, col("wspd"))).alias("avg_wind_speed"),
            spark_sum("prcp").alias("total_precipitation"),
            count(when(during_match, lit(1))).alias("weather_observations"),
            count("prcp").alias("precipitation_observations")
        )

        # data quality after transformation
        logger.info(f"Weather records (after cleaning): {silver_weather.count()}")
        logger.info(f"Unique match IDs (after cleaning): {silver_weather.select('match_id').distinct().count()}")
        logger.info(f"Duplicate match IDs (after cleaning): {silver_weather.groupBy('match_id').count().filter(col('count') > 1).count()}")

        for column in ["avg_temp", "avg_rel_humidity", "avg_wind_speed", "total_precipitation"]:
            missing = silver_weather.filter(col(column).isNull()).count()
            logger.info(f"Missing values in {column}: {missing}")

        return silver_weather


    def save_silver_data(self, df: DataFrame, category: str):
        """Sace specific silver data to parquet."""
        logger.info(f"Writing Silver data to parquet for saving of {category}.")

        df.write.mode("overwrite").parquet(
            f"{self.silver_dir}/{category}"
        )

        logger.info(f"Finished saving Silver data for {category}.")
    #endregion

    #region Gold Layer
    def load_gold_input(self, category: str):
        """Load specified silver dataset for gold processing."""
        logger.info(f"Loading Silver data for {category}.")

        df = self.spark.read.parquet(f"{self.silver_dir}/{category}")

        return df


    def create_match_stats(self, silver_matches: DataFrame, silver_events: DataFrame):
        """Aggregation of event stats per match and combine them with match and weather data"""
        logger.info("Creating Gold match statistics.")

        is_pass = col("event_type") == "Pass"
        is_shot = col("event_type") == "Shot"
        is_foul = col("event_type") == "Foul Committed"

        pass_outcome = col("pass.outcome.name")
        card_type = col("foul_committed.card.name")

        valid_pass = is_pass & (pass_outcome.isNull() | pass_outcome.isin("Out", "Incomplete", "Pass Offside"))

        # aggregation of event stats per match
        match_stats = silver_events.groupBy("match_id").agg(
            count(when(is_pass, 1)).alias("total_passes"),
            count(when(valid_pass, 1)).alias("valid_passes"),
            count(when(is_pass & pass_outcome.isNull(), 1)).alias("completed_passes"),
            avg(when(is_pass, col("pass.length"))).alias("avg_pass_length"),
            count(when(is_pass & (col("pass.height.name") == "High Pass"), 1)).alias("high_passes"),
            count(when(is_pass & (col("pass.cross") == True), 1)).alias("total_crosses"),
            count(when(is_shot, 1)).alias("total_shots"),
            spark_sum(when(is_shot, col("shot.statsbomb_xg"))).alias("total_xg"),
            count(when(is_foul, 1)).alias("total_fouls"),
            count(when(is_foul & (card_type == "Yellow Card"), 1)).alias("yellow_cards"),
            count(when(is_foul & (card_type == "Second Yellow"), 1)).alias("second_yellow_cards"),
            count(when(is_foul & (card_type == "Red Card"), 1)).alias("red_cards")
        )

        # calculation match stats
        match_stats = match_stats.withColumn("pass_accuracy", when(col("valid_passes") > 0, col("completed_passes") / col("valid_passes") * 100)
        ).withColumn("high_pass_percentage", when(col("total_passes") > 0, col("high_passes") / col("total_passes") * 100)
        ).withColumn("total_yellow_cards", col("yellow_cards") + col("second_yellow_cards")
        ).withColumn("total_red_cards", col("red_cards") + col("second_yellow_cards")
        ).withColumn("card_percentage", when(col("total_fouls") > 0, (col("yellow_cards") + col("second_yellow_cards") + col("red_cards")) / col("total_fouls") * 100))

        # combining match stats with match and weather data
        gold_match_stats = silver_matches.join(
            match_stats,
            on="match_id",
            how="left"
        ).withColumn("total_goals", col("home_score") + col("away_score"))

        return gold_match_stats


    def create_team_stats(self, silver_matches: DataFrame, silver_events: DataFrame):
        """Aggregation of passing stats for a specific team per match and combine with match and weather data."""
        logger.info("Creating Gold team statistics.")

        is_pass = col("event_type") == "Pass"
        pass_outcome = col("pass.outcome.name")

        valid_pass = is_pass & (pass_outcome.isNull() | pass_outcome.isin("Out", "Incomplete", "Pass Offside"))

        # aggregation of passing stats per team per match
        team_stats = silver_events.filter(is_pass).groupBy("match_id", "team").agg(
            count("*").alias("total_passes"),
            count(when(valid_pass, 1)).alias("valid_passes"),
            count(when(pass_outcome.isNull(), 1)).alias("completed_passes"),
            avg("pass.length").alias("avg_pass_length"),
            count(when(col("pass.height.name") == "High Pass", 1)).alias("high_passes"),
            count(when(col("pass.cross") == True, 1)).alias("total_crosses")
        )

        # calculations team stats
        team_stats = team_stats.withColumn("pass_accuracy", when(col("valid_passes") > 0, col("completed_passes") / col("valid_passes") * 100)
        ).withColumn("high_pass_percentage", col("high_passes") / col("total_passes") * 100)

        # combining the team stats with match and weather data
        gold_team_stats = team_stats.join(
            silver_matches.select("match_id", "season", "match_date", "stadium", "avg_temp", "avg_rel_humidity", "avg_wind_speed", "total_precipitation"),
            on="match_id",
            how="left"
        )

        return gold_team_stats


    def categorize_weather(self, df: DataFrame):
        """Using predefined tresholds to categorize temperature, humidity, and wind conditions."""
        logger.info("Categorizing weather conditions.")

        return df.withColumn("temperature_category", when(col("avg_temp") < 10, "Cold")
            .when(col("avg_temp") <= 20, "Moderate")
            .when(col("avg_temp") > 20, "Warm")
        ).withColumn("humidity_category", when(col("avg_rel_humidity") < 60, "Low")
            .when(col("avg_rel_humidity") <= 80, "Moderate")
            .when(col("avg_rel_humidity") > 80, "High")
        ).withColumn("wind_category", when(col("avg_wind_speed") < 8, "Low")
            .when(col("avg_wind_speed") <= 18, "Moderate")
            .when(col("avg_wind_speed") > 18, "High")
        )


    def aggregate_football_analytics(self, df: DataFrame, weather_category: str):
        """Aggregation of the team passing stats by weather categories.
        Groups containing at least five matches are flagged as having a sufficient
        sample size based on the treshold"""
        logger.info(f"Aggregating football analytics for {weather_category}.")

        return df.filter(col(weather_category).isNotNull()).groupBy("team", weather_category).agg(
            count("*").alias("matches"),
            avg("pass_accuracy").alias("avg_pass_accuracy"),
            avg("avg_pass_length").alias("avg_pass_length"),
            avg("high_pass_percentage").alias("avg_high_pass_percentage"),
            avg("total_passes").alias("avg_passes"),
            avg("total_crosses").alias("avg_crosses")
        ).withColumn("sufficient_sample", col("matches") >= 5)


    def categorize_match_result(self, df: DataFrame):
        """Categorizes results into home wins, away wins, and draws."""
        logger.info("Categorizing match results.")

        return df.withColumn("match_result", when(col("home_score") > col("away_score"), "Home Win")
            .when(col("home_score") < col("away_score"), "Away Win")
            .otherwise("Draw")
        )


    def aggregate_match_outcomes(self, df: DataFrame, weather_category: str):
        """Aggregations of scoring stats and match result distributions by each weather category."""
        logger.info(f"Aggregating match outcomes for {weather_category}.")

        return df.filter(col(weather_category).isNotNull()).groupBy(weather_category).agg(
            count("*").alias("matches"),
            avg("total_goals").alias("avg_goals"),
            avg("total_shots").alias("avg_shots"),
            avg("total_xg").alias("avg_xg"),
            count(when(col("match_result") == "Home Win", 1)).alias("home_wins"),
            count(when(col("match_result") == "Away Win", 1)).alias("away_wins"),
            count(when(col("match_result") == "Draw", 1)).alias("draws")
        ).withColumn("home_win_percentage", col("home_wins") / col("matches") * 100
        ).withColumn("away_win_percentage", col("away_wins") / col("matches") * 100
        ).withColumn("draw_percentage", col("draws") / col("matches") * 100)


    def aggregate_referee_decisions(self, df: DataFrame, weather_category: str):
        """Aggregation of fouls and cards stats by weather category."""
        logger.info(f"Aggregating referee decisions for {weather_category}.")

        return df.filter(col(weather_category).isNotNull()).groupBy(weather_category).agg(
            count("*").alias("matches"),
            avg("total_fouls").alias("avg_fouls"),
            avg("total_yellow_cards").alias("avg_yellow_cards"),
            avg("total_red_cards").alias("avg_red_cards"),
            avg("card_percentage").alias("avg_card_percentage")
        )


    def aggregate_stadium_weather(self, silver_matches: DataFrame):
        """Aggregation of weather stats and data coverage per stadium.
        Calculates the frequency of specific weather conditions based
        on matches with available weather data."""
        logger.info("Aggregating stadium weather statistics.")

        stadium_weather = silver_matches.groupBy("stadium").agg(
            count("*").alias("total_matches"),
            count("avg_temp").alias("matches_with_temperature"),
            count("avg_rel_humidity").alias("matches_with_humidity"),
            count("avg_wind_speed").alias("matches_with_wind"),
            avg("avg_temp").alias("avg_temperature"),
            spark_min("avg_temp").alias("min_temperature"),
            spark_max("avg_temp").alias("max_temperature"),
            avg("avg_rel_humidity").alias("avg_humidity"),
            avg("avg_wind_speed").alias("avg_wind_speed"),
            spark_max("avg_wind_speed").alias("max_wind_speed"),
            count(when(col("avg_temp") < 10, 1)).alias("cold_matches"),
            count(when(col("avg_temp") > 20, 1)).alias("warm_matches"),
            count(when(col("avg_rel_humidity") > 80, 1)).alias("high_humidity_matches"),
            count(when(col("avg_wind_speed") > 18, 1)).alias("high_wind_matches")
        )

        # calculation of weather coverage
        stadium_weather = stadium_weather.withColumn("temperature_coverage", col("matches_with_temperature") / col("total_matches") * 100
        ).withColumn("humidity_coverage", col("matches_with_humidity") / col("total_matches") * 100
        ).withColumn("wind_coverage", col("matches_with_wind") / col("total_matches") * 100)

        # calculation of percentages based on available weather data
        stadium_weather = stadium_weather.withColumn("cold_percentage", when(col("matches_with_temperature") > 0,
                col("cold_matches") / col("matches_with_temperature") * 100)
        ).withColumn("warm_percentage", when(col("matches_with_temperature") > 0,
                col("warm_matches") / col("matches_with_temperature") * 100)
        ).withColumn("high_humidity_percentage", when(col("matches_with_humidity") > 0,
                col("high_humidity_matches") / col("matches_with_humidity") * 100)
        ).withColumn("high_wind_percentage", when(col("matches_with_wind") > 0,
                col("high_wind_matches") / col("matches_with_wind") * 100))

        return stadium_weather


    def save_gold_data(self, df: DataFrame, category: str):
        """Saves the gold dataset as parquet files."""
        logger.info(f"Writing Gold data to Parquet for {category}.")

        df.write.mode("overwrite").parquet(f"{self.gold_dir}/{category}")

        logger.info(f"Finished saving Gold data for {category}.")

    #endregion