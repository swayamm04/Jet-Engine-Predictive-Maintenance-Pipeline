import datetime
import json
import os
import random
import threading
import time
from typing import Dict, List, Optional

import pandas as pd
import xgboost as xgb

RAW_COLUMNS: List[str] = [
    "unit", "cycle",
    "Altitude", "Mach", "TRA",
    "T2", "T24", "T30", "T50", "P2",
    "P15", "P30", "Nf", "Nc", "epr",
    "Ps30", "phi", "NRf", "NRc", "BPR",
    "farB", "htBleed", "Nf_dmd", "PCNfR_dmd", "W31",
    "W32",
]

ACTIVE_SENSORS: List[str] = [
    "T24", "T30", "T50",
    "P15", "P30", "Nf",
    "Nc", "Ps30", "phi",
    "NRf", "NRc", "BPR",
    "htBleed", "W31", "W32",
]

CRITICAL_SENSOR_DESCRIPTIONS: List[str] = [
    "Total temperature at LPT outlet (T50)",
    "Static pressure at HPC outlet (Ps30)",
    "Physical core speed (Nc)",
    "Total temperature at HPC outlet (T30)",
    "Bypass ratio (BPR)",
]


class DemoRunner:
    """Thread-safe controller that streams real NASA C-MAPSS units through XGBoost for live UI demos."""

    def __init__(
        self,
        model_path: str = "models/xgboost_fd001.json",
        work_orders_dir: str = "Data/work_orders",
        data_dir: str = "Data/raw/NASA",
    ):
        self.model_path = model_path
        self.work_orders_dir = work_orders_dir
        self.data_dir = data_dir

        self._lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._model: Optional[xgb.XGBRegressor] = None

        self.running = False
        self.dataset = "test_FD001.txt"
        self.rul_threshold = 60.0
        self.delay_seconds = 1.0
        self.batch_units = 3
        self.total_units = 0
        self.processed_units = 0
        self.last_scored_unit: Optional[int] = None
        self.events: List[dict] = []

        self._prepared_units: List[int] = []
        self._grouped_data: Dict[int, pd.DataFrame] = {}
        self._cursor = 0

    def _get_model(self) -> xgb.XGBRegressor:
        if self._model is None:
            model = xgb.XGBRegressor()
            model.load_model(self.model_path)
            self._model = model
        return self._model

    def _log_event(self, message: str, level: str = "info") -> None:
        entry = {
            "time": datetime.datetime.now().strftime("%H:%M:%S"),
            "message": message,
            "level": level,
        }
        self.events.insert(0, entry)
        self.events = self.events[:25]

    def _prepare_dataset(self, dataset: str) -> None:
        filepath = os.path.join(self.data_dir, dataset)
        if not os.path.exists(filepath):
            raise FileNotFoundError(f"Dataset not found: {filepath}")

        df = pd.read_csv(filepath, sep=r"\s+", header=None, names=RAW_COLUMNS)
        df["unit"] = df["unit"].astype(int)
        df["cycle"] = df["cycle"].astype(int)
        df = df.sort_values(["unit", "cycle"]).reset_index(drop=True)

        # Compute exact 5-cycle rolling mean, sample std (ddof=1), and 1-cycle diff per unit.
        grouped = df.groupby("unit", sort=False)
        for sensor in ACTIVE_SENSORS:
            df[f"{sensor}_roll_mean"] = grouped[sensor].transform(lambda s: s.rolling(5, min_periods=1).mean())
            df[f"{sensor}_roll_std"] = grouped[sensor].transform(lambda s: s.rolling(5, min_periods=2).std(ddof=1))
            df[f"{sensor}_diff"] = grouped[sensor].diff(1)

        df["_row_num"] = grouped.cumcount() + 1
        df = df[df["_row_num"] >= 5].drop(columns=["_row_num"]).reset_index(drop=True)

        model = self._get_model()
        features = list(model.feature_names_in_)
        df["Predicted_RUL"] = model.predict(df[features])

        self._grouped_data = {int(u): grp.copy() for u, grp in df.groupby("unit", sort=True)}
        self._prepared_units = sorted(self._grouped_data.keys())
        self.total_units = len(self._prepared_units)

    def _existing_open_units(self) -> set:
        units = set()
        if not os.path.exists(self.work_orders_dir):
            return units
        for fname in os.listdir(self.work_orders_dir):
            if not fname.endswith(".json"):
                continue
            try:
                with open(os.path.join(self.work_orders_dir, fname), "r", encoding="utf-8") as f:
                    data = json.load(f)
                if data.get("status", "OPEN") == "OPEN" and "unit_id" in data:
                    units.add(int(data["unit_id"]))
            except Exception:
                continue
        return units

    def _write_work_order(self, unit: int, cycle: int, rul: float) -> dict:
        os.makedirs(self.work_orders_dir, exist_ok=True)
        timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"WORK_ORDER_Unit_{unit}_{timestamp}.json"
        filepath = os.path.join(self.work_orders_dir, filename)
        sensor = random.choice(CRITICAL_SENSOR_DESCRIPTIONS)

        ticket = {
            "ticket_id": f"WO-U{unit}-{timestamp}",
            "priority": "CRITICAL",
            "unit_id": unit,
            "failure_detected_at_cycle": cycle,
            "predicted_remaining_useful_life": round(float(rul), 2),
            "action_required": f"Schedule immediate inspection. Critical degradation detected in {sensor}.",
            "status": "OPEN",
            "generated_by": "Autonomous Agent",
        }
        with open(filepath, "w", encoding="utf-8") as f:
            json.dump(ticket, f, indent=4)
        return ticket

    def _process_next_batch_locked(self) -> int:
        if self._cursor >= len(self._prepared_units):
            return 0

        batch = self._prepared_units[self._cursor : self._cursor + self.batch_units]
        existing_units = self._existing_open_units()
        alerts_created = 0

        for unit in batch:
            unit_df = self._grouped_data[unit]
            alerts = unit_df[unit_df["Predicted_RUL"] < self.rul_threshold]
            if not alerts.empty and unit not in existing_units:
                first_alert = alerts.iloc[0]
                ticket = self._write_work_order(
                    unit=unit,
                    cycle=int(first_alert["cycle"]),
                    rul=float(first_alert["Predicted_RUL"]),
                )
                existing_units.add(unit)
                alerts_created += 1
                self._log_event(
                    f"Unit {unit} flagged at cycle {ticket['failure_detected_at_cycle']} (RUL: {ticket['predicted_remaining_useful_life']} cycles)",
                    level="alert",
                )
            self.last_scored_unit = unit

        self._cursor += len(batch)
        self.processed_units = self._cursor
        if alerts_created == 0 and batch:
            self._log_event(f"Scored units {batch[0]}–{batch[-1]}: nominal", level="info")
        return len(batch)

    def start(
        self,
        dataset: str = "test_FD001.txt",
        rul_threshold: float = 60.0,
        delay_seconds: float = 1.0,
        batch_units: int = 3,
    ) -> dict:
        with self._lock:
            if self.running:
                return self.status()

            needs_reload = (dataset != self.dataset) or not self._prepared_units or self._cursor >= len(self._prepared_units)
            self.dataset = dataset
            self.rul_threshold = float(rul_threshold)
            self.delay_seconds = max(0.1, float(delay_seconds))
            self.batch_units = max(1, int(batch_units))

            if needs_reload:
                self._prepare_dataset(dataset)
                self._cursor = 0
                self.processed_units = 0
                self.last_scored_unit = None

            self._stop_event.clear()
            self.running = True
            self._log_event(
                f"Started live demo on {dataset} (threshold < {self.rul_threshold:g} cycles)",
                level="info",
            )
            self._thread = threading.Thread(target=self._run_loop, daemon=True)
            self._thread.start()
            return self.status()

    def _run_loop(self) -> None:
        while not self._stop_event.is_set():
            with self._lock:
                processed = self._process_next_batch_locked()
                if processed == 0 or self._cursor >= len(self._prepared_units):
                    self.running = False
                    self._log_event("Demo stream completed all engines.", level="success")
                    break
                delay = self.delay_seconds
            if self._stop_event.wait(delay):
                break

    def step(
        self,
        dataset: str = "test_FD001.txt",
        rul_threshold: float = 60.0,
        batch_units: int = 3,
    ) -> dict:
        with self._lock:
            if dataset != self.dataset or not self._prepared_units:
                self.dataset = dataset
                self._prepare_dataset(dataset)
                self._cursor = 0
                self.processed_units = 0
                self.last_scored_unit = None

            self.rul_threshold = float(rul_threshold)
            self.batch_units = max(1, int(batch_units))

            if self._cursor >= len(self._prepared_units):
                self._cursor = 0
                self.processed_units = 0

            self._process_next_batch_locked()
            return self.status()

    def stop(self) -> dict:
        self._stop_event.set()
        thread = None
        with self._lock:
            self.running = False
            thread = self._thread
            self._log_event("Demo stream paused.", level="info")
        if thread and thread.is_alive() and threading.current_thread() is not thread:
            thread.join(timeout=2.0)
        return self.status()

    def reset(self) -> dict:
        self._stop_event.set()
        thread = None
        with self._lock:
            self.running = False
            thread = self._thread
        if thread and thread.is_alive() and threading.current_thread() is not thread:
            thread.join(timeout=2.0)
        with self._lock:
            self._cursor = 0
            self.processed_units = 0
            self.last_scored_unit = None
            self.events = []
            self._log_event("Demo reset to initial state.", level="info")
            return self.status()

    def status(self) -> dict:
        return {
            "running": self.running,
            "dataset": self.dataset,
            "rul_threshold": self.rul_threshold,
            "delay_seconds": self.delay_seconds,
            "processed_units": self.processed_units,
            "total_units": self.total_units,
            "last_scored_unit": self.last_scored_unit,
            "events": self.events,
        }
