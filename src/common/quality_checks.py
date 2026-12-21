
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

def validate_metrics(df, expressions, expected, stage):

    # 1. 执行聚合，得到质量指标
    metrics = df.selectExpr(*expressions).first().asDict()

    print(f"=== {stage} ===")
    print(metrics)

    # 2. 比较实际指标与预期值
    errors = {}

    for name, expected_value in expected.items():

        actual_value = metrics.get(name)

        if actual_value != expected_value:
            errors[name] = {
                "actual": actual_value,
                "expected": expected_value
            }

    # 3. 不满足质量要求则中止
    if errors:
        raise ValueError(
            f"{stage} validation failed: {errors}"
        )

    print(f"{stage} validation passed")

    return metrics