# Compatibility entry point; business implementation lives in training.py.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))
from forecast.training import (SOURCE, METRICS_TABLE, EVALUATION_TABLE, MODEL_ROOT,
    BASELINES, FEATURE_COLUMNS, build_estimators, build_pipeline, evaluate,
    check_prediction, predict_rows, train)

def predict(df, name, model=None):
    return predict_rows(df, name, model, strict=False)

def main():
    train()

if __name__ == "__main__":
    main()
