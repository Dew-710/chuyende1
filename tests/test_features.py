from fraud_detection.features import numeric_feature_columns, risk_level


def test_numeric_feature_columns_excludes_ids_and_labels() -> None:
    columns = [
        ("sim_idx", "bigint"),
        ("label_scam", "bigint"),
        ("split", "string"),
        ("out_per_day", "double"),
        ("max_out_day", "bigint"),
    ]
    assert numeric_feature_columns(columns) == ["out_per_day", "max_out_day"]


def test_risk_level_boundaries() -> None:
    assert risk_level(0.1) == "Bình thường"
    assert risk_level(0.25) == "Theo dõi"
    assert risk_level(0.5) == "Cao"
    assert risk_level(0.8) == "Nghiêm trọng"
