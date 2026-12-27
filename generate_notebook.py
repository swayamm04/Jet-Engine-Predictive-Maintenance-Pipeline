import nbformat as nbf

nb = nbf.v4.new_notebook()

nb.cells = [
    nbf.v4.new_markdown_cell("# Model Selection Validation: Random Forest vs XGBoost\nThis notebook practically proves why **XGBoost** was selected over **Random Forest** for final hyperparameter tuning, even if Random Forest showed strong initial baseline performance.\n\nWe will use **Optuna** to tune both models on a sample of the data to demonstrate XGBoost's higher performance ceiling."),
    
    nbf.v4.new_code_cell("""import pandas as pd
import numpy as np
import optuna
from sklearn.model_selection import train_test_split
from sklearn.ensemble import RandomForestRegressor
from xgboost import XGBRegressor
from sklearn.metrics import mean_squared_error
import os
import warnings

warnings.filterwarnings('ignore')
optuna.logging.set_verbosity(optuna.logging.WARNING)"""),
    
    nbf.v4.new_markdown_cell("## 1. Load Data\nWe load the processed training features and sample a subset for this proof of concept."),
    nbf.v4.new_code_cell("""# Load data
train_dir = r"../Data/processed/FD001/train_features"
files = [os.path.join(train_dir, f) for f in os.listdir(train_dir) if f.endswith('.parquet')]
df = pd.concat([pd.read_parquet(f) for f in files])

# Sample 30% of data to ensure the proof runs in a reasonable time
df = df.sample(frac=0.3, random_state=42)

# Drop non-feature columns
drop_cols = ['unit', 'cycle', 'RUL', 'features']
features = [c for c in df.columns if c not in drop_cols]

X = df[features]
y = df['RUL']

# Split for validation
X_train, X_val, y_train, y_val = train_test_split(X, y, test_size=0.2, random_state=42)

print(f"Data loaded. Training on {len(X_train)} samples, Validating on {len(X_val)} samples.")"""),

    nbf.v4.new_markdown_cell("## 2. Baseline Evaluation\nLet's see how they perform out-of-the-box on this split."),
    nbf.v4.new_code_cell("""# Random Forest Baseline
rf_base = RandomForestRegressor(random_state=42, n_jobs=-1)
rf_base.fit(X_train, y_train)
rf_base_rmse = np.sqrt(mean_squared_error(y_val, rf_base.predict(X_val)))

# XGBoost Baseline
xgb_base = XGBRegressor(random_state=42, n_jobs=-1)
xgb_base.fit(X_train, y_train)
xgb_base_rmse = np.sqrt(mean_squared_error(y_val, xgb_base.predict(X_val)))

print(f"Random Forest Baseline RMSE: {rf_base_rmse:.4f}")
print(f"XGBoost Baseline RMSE:       {xgb_base_rmse:.4f}")"""),

    nbf.v4.new_markdown_cell("## 3. Optuna Tuning: Random Forest\nWe run 10 Optuna trials to tune Random Forest parameters."),
    nbf.v4.new_code_cell("""def objective_rf(trial):
    param = {
        'n_estimators': trial.suggest_int('n_estimators', 50, 300),
        'max_depth': trial.suggest_int('max_depth', 5, 30),
        'min_samples_split': trial.suggest_int('min_samples_split', 2, 15),
        'min_samples_leaf': trial.suggest_int('min_samples_leaf', 1, 10),
    }
    
    model = RandomForestRegressor(**param, random_state=42, n_jobs=-1)
    model.fit(X_train, y_train)
    preds = model.predict(X_val)
    return np.sqrt(mean_squared_error(y_val, preds))

study_rf = optuna.create_study(direction='minimize')
study_rf.optimize(objective_rf, n_trials=10)
rf_best_rmse = study_rf.best_value

print(f"Best Random Forest Optuna RMSE: {rf_best_rmse:.4f}")"""),

    nbf.v4.new_markdown_cell("## 4. Optuna Tuning: XGBoost\nWe run 10 Optuna trials to tune XGBoost parameters."),
    nbf.v4.new_code_cell("""def objective_xgb(trial):
    param = {
        'n_estimators': trial.suggest_int('n_estimators', 50, 300),
        'max_depth': trial.suggest_int('max_depth', 3, 10),
        'learning_rate': trial.suggest_float('learning_rate', 0.01, 0.3, log=True),
        'subsample': trial.suggest_float('subsample', 0.6, 1.0),
        'colsample_bytree': trial.suggest_float('colsample_bytree', 0.6, 1.0)
    }
    
    model = XGBRegressor(**param, random_state=42, n_jobs=-1)
    model.fit(X_train, y_train)
    preds = model.predict(X_val)
    return np.sqrt(mean_squared_error(y_val, preds))

study_xgb = optuna.create_study(direction='minimize')
study_xgb.optimize(objective_xgb, n_trials=10)
xgb_best_rmse = study_xgb.best_value

print(f"Best XGBoost Optuna RMSE: {xgb_best_rmse:.4f}")"""),

    nbf.v4.new_markdown_cell("## 5. Conclusion\nComparing the final results after giving both models an equal chance to optimize via Optuna."),
    nbf.v4.new_code_cell("""print("="*50)
print("FINAL VALIDATION RESULTS")
print("="*50)
print(f"Random Forest Baseline -> Optuna: {rf_base_rmse:.4f} -> {rf_best_rmse:.4f} (Improvement: {rf_base_rmse - rf_best_rmse:.4f})")
print(f"XGBoost Baseline       -> Optuna: {xgb_base_rmse:.4f} -> {xgb_best_rmse:.4f} (Improvement: {xgb_base_rmse - xgb_best_rmse:.4f})")
print("="*50)

if xgb_best_rmse < rf_best_rmse:
    print("CONCLUSION: XGBoost wins. This practically proves that tuning XGBoost yields a mathematically superior model compared to tuning Random Forest.")
else:
    print("CONCLUSION: Random Forest wins on this sample.")""")
]

with open(r'Notebook/07_rf_vs_xgb_optuna_proof.ipynb', 'w', encoding='utf-8') as f:
    nbf.write(nb, f)
