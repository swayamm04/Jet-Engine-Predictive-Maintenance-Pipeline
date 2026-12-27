import pandas as pd
import numpy as np
from sklearn.model_selection import RandomizedSearchCV, train_test_split
from sklearn.ensemble import RandomForestRegressor
from xgboost import XGBRegressor
from sklearn.metrics import mean_squared_error
import warnings
import os

warnings.filterwarnings('ignore')

def main():
    print("Loading data...")
    train_dir = os.path.join(os.path.dirname(__file__), "Data", "processed", "FD001", "train_features")
    # Read all parquet files in the directory
    files = [os.path.join(train_dir, f) for f in os.listdir(train_dir) if f.endswith('.parquet')]
    df = pd.concat([pd.read_parquet(f) for f in files])
    
    # Sample data to make the proof fast
    df = df.sample(frac=0.3, random_state=42)
    
    # Assuming standard feature columns and target 'RUL'
    # Will drop standard non-feature columns if they exist
    drop_cols = ['unit', 'cycle', 'RUL', 'features']
    features = [c for c in df.columns if c not in drop_cols]
    
    X = df[features]
    y = df['RUL']
    
    X_train, X_val, y_train, y_val = train_test_split(X, y, test_size=0.2, random_state=42)
    
    print(f"Data loaded. Training on {len(X_train)} samples.\n")
    
    # 1. Baseline Models
    print("--- EVALUATING BASELINES ---")
    rf_base = RandomForestRegressor(random_state=42, n_jobs=-1)
    rf_base.fit(X_train, y_train)
    rf_base_pred = rf_base.predict(X_val)
    rf_base_rmse = np.sqrt(mean_squared_error(y_val, rf_base_pred))
    print(f"Random Forest Baseline RMSE: {rf_base_rmse:.4f}")
    
    xgb_base = XGBRegressor(random_state=42, n_jobs=-1)
    xgb_base.fit(X_train, y_train)
    xgb_base_pred = xgb_base.predict(X_val)
    xgb_base_rmse = np.sqrt(mean_squared_error(y_val, xgb_base_pred))
    print(f"XGBoost Baseline RMSE:       {xgb_base_rmse:.4f}\n")
    
    # 2. Tuning Models
    print("--- TUNING MODELS (Randomized Search) ---")
    rf_param_grid = {
        'n_estimators': [100, 200],
        'max_depth': [10, 20, None],
        'min_samples_split': [2, 5, 10]
    }
    xgb_param_grid = {
        'n_estimators': [100, 200, 300],
        'max_depth': [3, 6, 9],
        'learning_rate': [0.01, 0.05, 0.1],
        'subsample': [0.8, 1.0]
    }
    
    rf_search = RandomizedSearchCV(RandomForestRegressor(random_state=42, n_jobs=-1), 
                                   param_distributions=rf_param_grid, 
                                   n_iter=5, cv=3, scoring='neg_root_mean_squared_error', 
                                   random_state=42, n_jobs=-1)
    rf_search.fit(X_train, y_train)
    rf_best_pred = rf_search.best_estimator_.predict(X_val)
    rf_best_rmse = np.sqrt(mean_squared_error(y_val, rf_best_pred))
    print(f"Random Forest Tuned RMSE:    {rf_best_rmse:.4f}")
    
    xgb_search = RandomizedSearchCV(XGBRegressor(random_state=42, n_jobs=-1), 
                                    param_distributions=xgb_param_grid, 
                                    n_iter=10, cv=3, scoring='neg_root_mean_squared_error', 
                                    random_state=42, n_jobs=-1)
    xgb_search.fit(X_train, y_train)
    xgb_best_pred = xgb_search.best_estimator_.predict(X_val)
    xgb_best_rmse = np.sqrt(mean_squared_error(y_val, xgb_best_pred))
    print(f"XGBoost Tuned RMSE:          {xgb_best_rmse:.4f}\n")
    
    print("--- CONCLUSION ---")
    rf_improvement = rf_base_rmse - rf_best_rmse
    xgb_improvement = xgb_base_rmse - xgb_best_rmse
    print(f"Random Forest Improved by: {rf_improvement:.4f} cycles")
    print(f"XGBoost Improved by:       {xgb_improvement:.4f} cycles")
    
    if xgb_best_rmse < rf_best_rmse:
        print("\nSUCCESS: XGBoost outperformed Random Forest after tuning!")
    else:
        print("\nRandom Forest still won (might need deeper XGBoost tuning).")

if __name__ == '__main__':
    main()
