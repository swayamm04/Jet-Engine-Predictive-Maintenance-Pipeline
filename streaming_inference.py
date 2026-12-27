import argparse
import datetime
import glob
import json
import os
import random
import sys
from typing import Dict, List, Optional

import pandas as pd
import pyspark.sql.functions as F
import xgboost as xgb
from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructField, StructType, StringType
from pyspark.sql.window import Window

RAW_COLUMNS: List[str] = [
    "unit", "cycle",
    "Altitude", "Mach", "TRA",
    "T2", "T24", "T30", "T50", "P2",
    "P15", "P30", "Nf", "Nc", "epr",
    "Ps30", "phi", "NRf", "NRc", "BPR",
    "farB", "htBleed", "Nf_dmd", "PCNfR_dmd", "W31",
    "W32",
]

NUMERIC_COLUMNS: List[str] = RAW_COLUMNS[2:]  # Altitude, Mach, TRA + 21 sensors

ACTIVE_SENSORS: List[str] = [
    "T24", "T30", "T50",
    "P15", "P30", "Nf",
    "Nc", "Ps30", "phi",
    "NRf", "NRc", "BPR",
    "htBleed", "W31", "W32",
]

MODEL_FEATURES: List[str] = NUMERIC_COLUMNS + [
    f"{sensor}_{stat}"
    for sensor in ACTIVE_SENSORS
    for stat in ("roll_mean", "roll_std", "diff")
]

CRITICAL_SENSOR_DESCRIPTIONS: List[str] = [
    "Total temperature at LPT outlet (T50)",
    "Static pressure at HPC outlet (Ps30)",
    "Physical core speed (Nc)",
    "Total temperature at HPC outlet (T30)",
    "Bypass ratio (BPR)",
]


def create_spark_session(
    app_name: str = "NASA-Streaming-Inference",
    include_kafka: bool = True,
) -> SparkSession:
    """Build and configure a SparkSession with Delta Lake (and optionally Kafka)."""
    hadoop_home = os.environ.get("HADOOP_HOME", r"E:\hadoop")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.hadoop.home.dir", hadoop_home)
        .config("hadoop.home.dir", hadoop_home)
    )
    extra_packages = ["org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"] if include_kafka else []
    spark = configure_spark_with_delta_pip(builder, extra_packages=extra_packages).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def load_xgboost_model(model_path: str = "models/xgboost_fd001.json") -> xgb.XGBRegressor:
    """Load the trained XGBoost RUL regression model from disk."""
    model = xgb.XGBRegressor()
    model.load_model(model_path)
    return model


class MaintenanceAgent:
    """Autonomous agent that creates deduplicated ERP-style JSON work orders on critical RUL alerts."""

    def __init__(self, output_dir: str = "Data/work_orders"):
        self.output_dir = output_dir
        os.makedirs(self.output_dir, exist_ok=True)
        self.active_tickets = self._load_existing_units()

    def _load_existing_units(self) -> set:
        """Seed active_tickets from existing work order files so restarts do not duplicate open alerts."""
        existing_units = set()
        for path in glob.glob(os.path.join(self.output_dir, "*.json")):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if data.get("status", "OPEN") == "OPEN" and "unit_id" in data:
                    existing_units.add(int(data["unit_id"]))
            except Exception:
                continue
        return existing_units

    def process_alerts(self, alerts_pdf: pd.DataFrame) -> List[dict]:
        """Generate work orders for newly alerted engine units."""
        created: List[dict] = []
        if alerts_pdf.empty:
            return created

        for _, row in alerts_pdf.iterrows():
            unit = int(row["unit"])
            cycle = int(row["cycle"])
            rul = round(float(row["Predicted_RUL"]), 2)

            if unit not in self.active_tickets:
                ticket = self._generate_work_order(unit, cycle, rul)
                self.active_tickets.add(unit)
                created.append(ticket)
        return created

    def _generate_work_order(self, unit: int, cycle: int, rul: float) -> dict:
        """Persist a JSON work order simulating an SAP/Maximo ERP ticket."""
        timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"WORK_ORDER_Unit_{unit}_{timestamp}.json"
        filepath = os.path.join(self.output_dir, filename)

        sensor = random.choice(CRITICAL_SENSOR_DESCRIPTIONS)
        ticket_data = {
            "ticket_id": f"WO-U{unit}-{timestamp}",
            "priority": "CRITICAL",
            "unit_id": unit,
            "failure_detected_at_cycle": cycle,
            "predicted_remaining_useful_life": rul,
            "action_required": f"Schedule immediate inspection. Critical degradation detected in {sensor}.",
            "status": "OPEN",
            "generated_by": "Autonomous Agent",
        }

        with open(filepath, "w", encoding="utf-8") as f:
            json.dump(ticket_data, f, indent=4)

        print(f"[AGENT ACTION] Generated Work Order: {filename} (RUL: {rul} cycles)")
        return ticket_data


def parse_raw_lines(raw_df: DataFrame) -> DataFrame:
    """Parse space-separated C-MAPSS text lines into typed Bronze DataFrame columns."""
    parsed_df = raw_df.filter(F.length(F.trim(F.col("value"))) > 0).select(
        F.split(F.trim(F.col("value")), r"\s+").alias("cols")
    )
    parsed_df = parsed_df.filter(F.size(F.col("cols")) >= len(RAW_COLUMNS))

    select_exprs = [
        F.col("cols").getItem(0).cast("integer").alias("unit"),
        F.col("cols").getItem(1).cast("integer").alias("cycle"),
    ] + [
        F.col("cols").getItem(idx).cast("double").alias(col_name)
        for idx, col_name in enumerate(RAW_COLUMNS[2:], start=2)
    ]
    return parsed_df.select(*select_exprs).filter(F.col("unit").isNotNull() & F.col("cycle").isNotNull())


def build_silver_features(bronze_df: DataFrame, min_cycles_per_unit: int = 5) -> DataFrame:
    """Compute 5-cycle rolling mean, rolling std, and 1-cycle diff for the 15 active sensors."""
    window_5 = Window.partitionBy("unit").orderBy("cycle").rowsBetween(-4, 0)
    lag_window = Window.partitionBy("unit").orderBy("cycle")

    silver_df = bronze_df
    for sensor in ACTIVE_SENSORS:
        silver_df = (
            silver_df
            .withColumn(f"{sensor}_roll_mean", F.avg(sensor).over(window_5))
            .withColumn(f"{sensor}_roll_std", F.stddev(sensor).over(window_5))
            .withColumn(f"{sensor}_diff", F.col(sensor) - F.lag(sensor, 1).over(lag_window))
        )

    if min_cycles_per_unit > 1:
        silver_df = (
            silver_df
            .withColumn("_row_number", F.row_number().over(lag_window))
            .filter(F.col("_row_number") >= min_cycles_per_unit)
            .drop("_row_number")
        )
    return silver_df


class StreamingPipelineProcessor:
    """Stateful micro-batch processor implementing Medallion (Bronze -> Silver -> Gold) scoring."""

    def __init__(
        self,
        spark: SparkSession,
        xgb_model: xgb.XGBRegressor,
        agent: MaintenanceAgent,
        delta_dir: str = "Data/delta",
        rul_threshold: float = 60.0,
    ):
        self.spark = spark
        self.xgb_model = xgb_model
        self.agent = agent
        self.delta_dir = delta_dir
        self.rul_threshold = rul_threshold
        self._unit_tail_history: Dict[int, pd.DataFrame] = {}

    def process_micro_batch(self, batch_df: DataFrame, batch_id: int) -> Optional[pd.DataFrame]:
        """Process a micro-batch through Bronze, Silver, XGBoost inference, Gold, and alerting."""
        parsed_df = parse_raw_lines(batch_df)
        if parsed_df.isEmpty():
            return None

        bronze_pdf = parsed_df.toPandas()
        parsed_df.write.format("delta").mode("append").save(os.path.join(self.delta_dir, "bronze"))

        # Prepend up to 4 prior cycles per unit so rolling windows work across micro-batch boundaries.
        new_keys = set(zip(bronze_pdf["unit"].astype(int), bronze_pdf["cycle"].astype(int)))
        history_frames = [
            self._unit_tail_history[int(u)]
            for u in bronze_pdf["unit"].unique()
            if int(u) in self._unit_tail_history
        ]
        if history_frames:
            combined_pdf = pd.concat(history_frames + [bronze_pdf], ignore_index=True)
            combined_pdf = (
                combined_pdf
                .drop_duplicates(subset=["unit", "cycle"], keep="last")
                .sort_values(["unit", "cycle"])
            )
            window_input_df = self.spark.createDataFrame(combined_pdf, schema=parsed_df.schema)
        else:
            combined_pdf = bronze_pdf.sort_values(["unit", "cycle"])
            window_input_df = parsed_df

        silver_all_df = build_silver_features(window_input_df, min_cycles_per_unit=5)
        silver_all_pdf = silver_all_df.toPandas()

        # Update per-unit 4-cycle history buffer for subsequent batches.
        for unit_val, group in combined_pdf.groupby("unit"):
            self._unit_tail_history[int(unit_val)] = group.sort_values("cycle").tail(4).copy()

        if silver_all_pdf.empty:
            return None

        # Keep only newly arrived rows from this batch that now have complete 5-cycle features.
        mask_new = [
            (int(u), int(c)) in new_keys
            for u, c in zip(silver_all_pdf["unit"], silver_all_pdf["cycle"])
        ]
        pdf = silver_all_pdf.loc[mask_new].copy()
        if pdf.empty:
            return None

        silver_new_df = self.spark.createDataFrame(pdf, schema=silver_all_df.schema)
        silver_new_df.write.format("delta").mode("append").save(os.path.join(self.delta_dir, "silver"))

        expected_features = (
            list(self.xgb_model.feature_names_in_)
            if hasattr(self.xgb_model, "feature_names_in_")
            else MODEL_FEATURES
        )
        X = pdf[expected_features]
        pdf["Predicted_RUL"] = self.xgb_model.predict(X)

        gold_df = self.spark.createDataFrame(pdf)
        gold_df.write.format("delta").mode("append").save(os.path.join(self.delta_dir, "gold"))

        alerts_pdf = pdf[pdf["Predicted_RUL"] < self.rul_threshold]

        print(f"\n--- Batch {batch_id} Processed ---")
        print(f"Total engines scored: {pdf['unit'].nunique()}")
        print(f"Critical Alerts (RUL < {self.rul_threshold:g}): {len(alerts_pdf)}")

        if not alerts_pdf.empty:
            print("AGENTIC TRIGGER ACTIVATED FOR UNITS:")
            print(alerts_pdf[["unit", "cycle", "Predicted_RUL"]].head(5))
            self.agent.process_alerts(alerts_pdf)

        return pdf


def run_streaming(
    source: str = "kafka",
    kafka_servers: str = "localhost:9092",
    topic: str = "engine_sensor_data",
    stream_dir: str = "Data/raw/streaming_input",
    model_path: str = "models/xgboost_fd001.json",
    work_orders_dir: str = "Data/work_orders",
    delta_dir: str = "Data/delta",
    rul_threshold: float = 60.0,
    once: bool = False,
) -> None:
    """Start the PySpark Structured Streaming pipeline from Kafka or a file directory."""
    spark = create_spark_session(include_kafka=(source == "kafka"))
    xgb_model = load_xgboost_model(model_path)
    print("XGBoost model loaded successfully for inference!")

    agent = MaintenanceAgent(output_dir=work_orders_dir)
    processor = StreamingPipelineProcessor(
        spark=spark,
        xgb_model=xgb_model,
        agent=agent,
        delta_dir=delta_dir,
        rul_threshold=rul_threshold,
    )

    if source == "kafka":
        raw_stream = (
            spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", kafka_servers)
            .option("subscribe", topic)
            .option("startingOffsets", "latest")
            .load()
        )
        string_stream = raw_stream.selectExpr("CAST(value AS STRING) as value")
        print(f"Kafka Streaming pipeline started. Listening to topic '{topic}'...")
    else:
        os.makedirs(stream_dir, exist_ok=True)
        schema = StructType([StructField("value", StringType(), True)])
        string_stream = spark.readStream.schema(schema).text(stream_dir)
        print(f"File Streaming pipeline started. Watching '{stream_dir}'...")

    writer = string_stream.writeStream.foreachBatch(processor.process_micro_batch)
    if once:
        query = writer.trigger(availableNow=True).start()
    else:
        query = writer.trigger(processingTime="5 seconds").start()
    query.awaitTermination()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Real-time Jet Engine RUL Streaming Inference")
    parser.add_argument("--source", choices=["kafka", "file"], default="kafka")
    parser.add_argument("--kafka-servers", default="localhost:9092")
    parser.add_argument("--topic", default="engine_sensor_data")
    parser.add_argument("--stream-dir", default="Data/raw/streaming_input")
    parser.add_argument("--model-path", default="models/xgboost_fd001.json")
    parser.add_argument("--work-orders-dir", default="Data/work_orders")
    parser.add_argument("--delta-dir", default="Data/delta")
    parser.add_argument("--rul-threshold", type=float, default=60.0)
    parser.add_argument("--once", action="store_true", help="Process available data once and exit")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_streaming(
        source=args.source,
        kafka_servers=args.kafka_servers,
        topic=args.topic,
        stream_dir=args.stream_dir,
        model_path=args.model_path,
        work_orders_dir=args.work_orders_dir,
        delta_dir=args.delta_dir,
        rul_threshold=args.rul_threshold,
        once=args.once,
    )
