<h1 align="center"> Autonomous Jet Engine Predictive Maintenance</h1>

<p align="center">
  <img src="https://readme-typing-svg.herokuapp.com?lines=Real-Time+Turbofan+RUL+Prediction;PySpark+%2B+Delta+Lake+Medallion+Pipeline;XGBoost+%2B+Optuna+Hyperparameter+Tuning;Autonomous+Maintenance+Agent+%26+FastAPI&center=true&width=550&height=50">
</p>

---

## 🚀 Overview

**Autonomous Jet Engine Predictive Maintenance** is an end-to-end streaming and batch machine learning platform that predicts the **Remaining Useful Life (RUL)** of turbofan engines and **autonomously dispatches maintenance work orders** when critical degradation is detected.

The system uses **Apache Spark (PySpark)** and **Delta Lake** in a **Medallion Architecture (Bronze → Silver → Gold)** paired with an **Optuna-tuned XGBoost** model and a **FastAPI** real-time fleet health dashboard.

👉 Designed for real-world applications like:
- Aerospace fleet health monitoring  
- Predictive & condition-based maintenance  
- Automated ERP work-order generation  

---

## 🧠 Model Architecture

| Component | Details |
|----------|--------|
| Model | XGBoost Regressor (`models/xgboost_fd001.json`) |
| Features | 69 Engineered Features (24 telemetry channels + 45 rolling/lag features) |
| Preprocessing | 5-cycle rolling mean, rolling std, and 1-cycle lag difference in PySpark |
| Optimization | Optuna Bayesian Hyperparameter Tuning (30 trials) |
| Evaluation | FD001 Test MAE: `23.29` cycles · Test RMSE: `33.19` cycles |

---

## 🧪 Telemetry & Sensor Parameters

- **Operational Settings**: `Altitude`, `Mach`, `TRA` (Throttle Resolver Angle)  
- **Core Active Sensors (15)**:  
  - `T24` (LPC outlet temp), `T30` (HPC outlet temp), `T50` (LPT outlet temp)  
  - `P15` (Bypass duct pressure), `P30` (HPC outlet pressure), `Ps30` (HPC static pressure)  
  - `Nf` (Physical fan speed), `Nc` (Physical core speed), `NRf`, `NRc`  
  - `phi` (Fuel flow / Ps30 ratio), `BPR` (Bypass ratio), `htBleed` (Bleed enthalpy)  
  - `W31` (HPT coolant bleed), `W32` (LPT coolant bleed)  
- **Additional Telemetry**: `T2`, `P2`, `epr`, `farB`, `Nf_dmd`, `PCNfR_dmd`  

---

## 📊 Features of the Application

✔️ Real-time Kafka (`engine_sensor_data`) & file-stream micro-batch ingestion (`--source kafka|file`)  
✔️ Medallion Lakehouse persistence (`Data/delta/bronze`, `silver`, `gold`) via Delta Lake  
✔️ Cross-batch 4-cycle history buffer for continuous 5-cycle rolling window inference  
✔️ Autonomous Maintenance Agent generating deduplicated ERP-style JSON work orders (`RUL < 60`)  
✔️ Prioritized **Danger List** sorted by lowest Remaining Useful Life  
✔️ Live-polling **LIFO Work Orders** feed with one-click demo reset (`/api/clear`)  
✔️ End-to-end automated verification suite (`tests/test_pipeline.py`)  

---

## 📊 Dataset

- 📊 **NASA C-MAPSS** Turbofan Engine Degradation Simulation Dataset (`FD001`–`FD004`)  
- 🧪 26 raw columns (`unit`, `cycle`, 3 operational settings, 21 physical sensors)  
- 🏷️ Target: Remaining Useful Life (`RUL`) in engine cycles  
- 📌 Early transient rows (`cycle < 5`) filtered after 5-cycle rolling window calculation  

---

## ⚙️ Tech Stack

| Layer | Technology |
|------|-----------|
| Frontend | HTML5, CSS3 (Glassmorphism), Vanilla JavaScript |
| Backend | FastAPI, Uvicorn |
| Streaming & Lakehouse | Apache Spark (PySpark), Delta Lake, Apache Kafka (KRaft) |
| ML & Tuning | XGBoost, Optuna, Scikit-learn |
| Data Processing | Pandas, NumPy, PyArrow |
| Model Persistence | XGBoost JSON (`models/xgboost_fd001.json`) |

---

## 🔄 Working Flow

1. 📝 Telemetry simulator (`kafka_producer.py` or `data_simulator.py`) streams C-MAPSS sensor rows  
2. ⚙️ PySpark Structured Streaming parses typed raw rows into **Delta Bronze**  
3. 🪟 Stateful windowing computes 5-cycle rolling mean, std, and lag diffs into **Delta Silver**  
4. 🌲 Tuned XGBoost model scores Remaining Useful Life (RUL) into **Delta Gold**  
5. 🚨 Autonomous Maintenance Agent generates JSON work orders in `Data/work_orders/` when `RUL < 60`  
6. 📈 FastAPI + live-polling Dashboard (`http://127.0.0.1:8000`) displays Danger List & LIFO tickets  

---

## 📈 Model Training Highlights

- Explored and engineered features across `Notebook/01_data_understanding.ipynb` → `03_test_data_engineering.ipynb`  
- Benchmarked baseline models against **XGBoost** (`Notebook/04_ml_modeling.ipynb`, `Notebook/07_rf_vs_xgb_optuna_proof.ipynb`, `prove_tuning.py`)  
- Applied **Optuna Bayesian optimization** (`Notebook/05_xgboost_optuna_tuning.ipynb`)  
- Achieved **23.29 cycles MAE** and **33.19 cycles RMSE** on the official FD001 test set  

📌 Streaming & inference pipeline implemented → `streaming_inference.py`  
📌 Dashboard API & UI implemented → `dashboard_api.py` & `static/index.html`  

---

## ⚙️ Run Locally

```powershell
# 1. Activate environment & install dependencies
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 2. (Optional) Start Apache Kafka in KRaft mode
.\start_kafka.bat

# 3. Start the FastAPI Fleet Health Dashboard
python dashboard_api.py

# 4. Run streaming inference (Kafka mode or File-stream mode)
python streaming_inference.py --source kafka
# Or without Kafka:
python streaming_inference.py --source file --once

# 5. Stream test telemetry (when running continuous Kafka/file mode)
python kafka_producer.py
# Or:
python data_simulator.py

# 6. Run automated tests
python -m unittest discover -s tests -v
```
