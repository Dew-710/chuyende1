from __future__ import annotations

from collections.abc import Iterable


EXCLUDED_COLUMNS = {
    "sim_idx",
    "label_scam",
    "split",
    "scam_type",
    "archetype",
    "ring_id",
    "evasive",
    "label_victim",
}


def numeric_feature_columns(columns_and_types: Iterable[tuple[str, str]]) -> list[str]:
    numeric_prefixes = ("tinyint", "smallint", "int", "bigint", "float", "double", "decimal")
    return [
        name
        for name, dtype in columns_and_types
        if name not in EXCLUDED_COLUMNS and dtype.lower().startswith(numeric_prefixes)
    ]


def risk_level(probability: float) -> str:
    if probability >= 0.8:
        return "Nghiêm trọng"
    if probability >= 0.5:
        return "Cao"
    if probability >= 0.25:
        return "Theo dõi"
    return "Bình thường"

