# Compatibility entry point; business implementation lives in prediction.py.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))
from forecast.prediction import main as run_prediction

def main():
    run_prediction(incremental=False)

if __name__ == "__main__":
    main()
