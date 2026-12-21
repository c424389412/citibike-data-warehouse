"""Standard library calendar regression; no server service needed."""
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/"src"))
from common.time_axis import elapsed_hours, feature_splits, local_hour_counts, target_epoch, hour_bounds
from datetime import datetime

assert elapsed_hours("2025-03-09","2025-03-09")==23
assert elapsed_hours("2025-11-02","2025-11-02")==25
assert elapsed_hours("2025-01-02","2025-03-30")==2111
assert elapsed_hours("2025-12-31","2026-01-01")==48
assert elapsed_hours("2024-02-28","2024-03-01")==72
assert feature_splits("2025-01-02","2025-01-30","2025-01-20","2025-01-25",100)=={"train":28800,"validation":12000,"test":12000}
assert feature_splits("2025-01-02","2025-02-27","2025-02-15","2025-02-21",100)=={"train":91200,"validation":14400,"test":14400}
assert ("weekend",2) not in local_hour_counts("2025-03-09","2025-03-09")
assert local_hour_counts("2025-11-02","2025-11-02")["weekend",1]==1
for t in ("2025-03-09 02:00:00","2025-11-02 01:00:00","2025-01-01 00:30:00"):
    try: target_epoch(t)
    except ValueError: pass
    else: raise AssertionError(t)
assert target_epoch("2025-03-09 03:00:00")-target_epoch("2025-03-09 01:00:00")==3600
print("[SUCCESS] Stage 4A1 calendar unit tests passed")
