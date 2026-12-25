from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st


ROOT_DIR = Path(__file__).resolve().parents[1]
FLOW_IMAGE_PATH = ROOT_DIR / "dashboard" / "assets" / "data_flow.svg"
sys.path.insert(0, str(ROOT_DIR))

from fraud_detection.config import (  # noqa: E402
    BATCH_PREDICTIONS_PATH,
    IMPORTANCE_PATH,
    LOCAL_STREAM_PATH,
    METRICS_PATH,
    STREAM_OUTPUT_URI,
)
from fraud_detection.features import risk_level  # noqa: E402


st.set_page_config(page_title="Telecom Fraud Command Center", page_icon="☎", layout="wide")
st.markdown(
    """
    <style>
      .stApp { background: #f6f7f9; color: #17191c; }
      [data-testid="stHeader"] { background: #f6f7f9; }
      [data-testid="stMetric"] { background: #ffffff; border: 1px solid #dfe3e8; border-radius: 6px; padding: 14px; }
      .flow-box { background:#ffffff; border:1px solid #dfe3e8; border-radius:8px; padding:16px 12px; min-height:118px; }
      .flow-box h4 { margin:0 0 8px 0; font-size:1rem; }
      .flow-box p { margin:0; color:#626a73; font-size:.86rem; line-height:1.35; }
      .flow-arrow { display:flex; align-items:center; justify-content:center; font-size:1.35rem; color:#9aa3ad; min-height:118px; }
      .story-callout { background:#fff; border-left:4px solid #e05a33; padding:16px 18px; border-radius:4px; line-height:1.55; }
      h1, h2, h3 { letter-spacing:0; }
    </style>
    """,
    unsafe_allow_html=True,
)


@st.cache_data(ttl=5)
def safe_http_json(url: str) -> dict | None:
    try:
        with urllib.request.urlopen(url, timeout=1.5) as response:
            return json.loads(response.read().decode("utf-8"))
    except (urllib.error.URLError, TimeoutError, ValueError, OSError):
        return None


@st.cache_data(ttl=5)
def infrastructure_status() -> dict[str, dict[str, str]]:
    hdfs = safe_http_json("http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus")
    yarn = safe_http_json("http://localhost:8088/ws/v1/cluster/metrics")
    nodemanager = safe_http_json("http://localhost:8042/ws/v1/node/info")
    history = safe_http_json("http://localhost:19888/ws/v1/history/info")
    try:
        from kafka import KafkaAdminClient

        admin = KafkaAdminClient(bootstrap_servers="localhost:29092", request_timeout_ms=1000)
        topics = admin.list_topics()
        admin.close()
        kafka_status = {"state": "Đang hoạt động", "detail": f"{len(topics)} chủ đề"}
    except Exception:
        kafka_status = {"state": "Chưa kết nối", "detail": "localhost:29092"}

    def state(payload: dict | None, detail: str) -> dict[str, str]:
        return {"state": "Đang hoạt động" if payload else "Chưa kết nối", "detail": detail if payload else "Không phản hồi"}

    yarn_metrics = (yarn or {}).get("clusterMetrics", {})
    yarn_detail = f"{yarn_metrics.get('availableMB', '?')} MB trống" if yarn else "Không phản hồi"
    spark = safe_http_json("http://localhost:4040/api/v1/applications")
    return {
        "Kafka": kafka_status,
        "HDFS NameNode": state(hdfs, "JMX phản hồi"),
        "YARN ResourceManager": state(yarn, yarn_detail),
        "YARN NodeManager": state(nodemanager, "API node phản hồi"),
        "JobHistoryServer": state(history, "API lịch sử phản hồi"),
        "Giao diện Spark": state(spark, "API ứng dụng phản hồi"),
    }


@st.cache_data(ttl=2)
def load_predictions() -> tuple[pd.DataFrame, str]:
    stream_path = Path(STREAM_OUTPUT_URI)
    stream_files = (
        sorted(
            (path for path in stream_path.glob("**/*.json") if path.stat().st_size),
            key=lambda path: path.stat().st_mtime,
            reverse=True,
        )
        if stream_path.exists()
        else []
    )
    if stream_files:
        frames = [pd.read_json(path, lines=True) for path in stream_files]
        merged = pd.concat(frames, ignore_index=True)
        if "sim_idx" in merged.columns:
            keys = ["sim_idx", "event_time"] if "event_time" in merged.columns else ["sim_idx"]
            merged = merged.drop_duplicates(subset=keys, keep="last")
        return merged, "Kafka + Spark Streaming"
    if LOCAL_STREAM_PATH.exists() and LOCAL_STREAM_PATH.stat().st_size:
        return pd.read_json(LOCAL_STREAM_PATH, lines=True), "Local stream"
    if BATCH_PREDICTIONS_PATH.exists():
        return pd.read_parquet(BATCH_PREDICTIONS_PATH), "Kết quả kiểm thử"
    return pd.DataFrame(), "Chưa có dữ liệu"


def load_json(path: Path, default: object) -> object:
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return default


def prepare_predictions(predictions: pd.DataFrame) -> pd.DataFrame:
    if predictions.empty:
        return predictions
    predictions = predictions.copy()
    predictions["fraud_probability"] = pd.to_numeric(predictions["fraud_probability"], errors="coerce").fillna(0)
    predictions["prediction"] = pd.to_numeric(predictions["prediction"], errors="coerce").fillna(0).astype(int)
    predictions["risk"] = predictions["fraud_probability"].map(risk_level)
    return predictions


def render_flow() -> None:
    if FLOW_IMAGE_PATH.exists():
        st.image(str(FLOW_IMAGE_PATH), use_container_width=True)
        return
    flow = [
        ("Dữ liệu", "Đặc trưng hành vi SIM và nhãn lịch sử"),
        ("Kafka", "Tiếp nhận sự kiện CDR liên tục"),
        ("Spark", "Đọc stream và biến đổi dữ liệu"),
        ("Random Forest", "Tính xác suất lừa đảo"),
        ("HDFS/YARN", "Lưu lịch sử và quản lý tài nguyên"),
        ("Giao diện", "Hiển thị cảnh báo cho người dùng"),
    ]
    st.caption("Luồng đi từ trái sang phải ở hàng đầu, sau đó chuyển xuống lớp lưu trữ và trình bày.")
    for row_start in (0, 3):
        columns = st.columns(3)
        for offset, (title, description) in enumerate(flow[row_start : row_start + 3]):
            with columns[offset]:
                st.markdown(f'<div class="flow-box"><h4>{title}</h4><p>{description}</p></div>', unsafe_allow_html=True)


def render_metrics(metrics: dict) -> None:
    metric_columns = st.columns(5)
    metric_columns[0].metric("PR-AUC", f"{float(metrics.get('area_under_pr', 0)):.3f}")
    metric_columns[1].metric("ROC-AUC", f"{float(metrics.get('area_under_roc', 0)):.3f}")
    metric_columns[2].metric("Độ chính xác cảnh báo", f"{float(metrics.get('precision', 0)):.3f}")
    metric_columns[3].metric("Độ bao phủ lừa đảo", f"{float(metrics.get('recall', 0)):.3f}")
    metric_columns[4].metric("F1", f"{float(metrics.get('f1', 0)):.3f}")


def render_live(predictions: pd.DataFrame, source_name: str, metrics: dict) -> None:
    st.subheader("Giám sát sự kiện")
    if predictions.empty:
        st.info("Chưa có sự kiện. Hãy chạy trình phát Kafka hoặc mô phỏng luồng cục bộ rồi bấm Làm mới.")
        return
    flagged = predictions[predictions["prediction"] == 1]
    metric_columns = st.columns(5)
    metric_columns[0].metric("Sự kiện", f"{len(predictions):,}")
    metric_columns[1].metric("Cảnh báo", f"{len(flagged):,}")
    metric_columns[2].metric("Tỷ lệ cảnh báo", f"{len(flagged) / max(len(predictions), 1):.1%}")
    source_label = "Kafka/Spark" if source_name == "Kafka + Spark Streaming" else source_name
    metric_columns[3].metric("Nguồn", source_label)
    metric_columns[4].metric("Độ bao phủ kiểm tra", f"{float(metrics.get('recall', 0)):.3f}")
    left, right = st.columns([3, 2])
    with left:
        bins = pd.cut(
            predictions["fraud_probability"],
            bins=[0, 0.1, 0.25, 0.5, 0.8, 1.001],
            labels=["0-10%", "10-25%", "25-50%", "50-80%", "80-100%"],
            include_lowest=True,
        )
        distribution = bins.value_counts(sort=False).rename_axis("Khoảng rủi ro").reset_index(name="Số SIM")
        fig = px.bar(distribution, x="Khoảng rủi ro", y="Số SIM", color="Số SIM", color_continuous_scale="OrRd")
        fig.update_layout(title="Phân phối xác suất lừa đảo", coloraxis_showscale=False, height=340)
        st.plotly_chart(fig, use_container_width=True)
    with right:
        scam = flagged.get("scam_type", pd.Series(dtype=str)).fillna("Chưa xác định").value_counts().head(8)
        if not scam.empty:
            fig = px.pie(values=scam.values, names=scam.index, hole=0.55)
            fig.update_layout(title="Loại lừa đảo trong cảnh báo", height=340)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Chưa có cảnh báo trong lô dữ liệu hiện tại.")
    st.subheader("Danh sách cảnh báo")
    threshold = st.slider("Ngưỡng hiển thị", 0.0, 1.0, 0.5, 0.05, key="live_threshold")
    alerts = predictions[predictions["fraud_probability"] >= threshold].sort_values("fraud_probability", ascending=False)
    columns = [
        column
        for column in ["sim_idx", "fraud_probability", "risk", "scam_type", "archetype", "out_per_day", "night_frac"]
        if column in alerts.columns
    ]
    display_alerts = alerts[columns].rename(
        columns={
            "sim_idx": "Mã SIM",
            "fraud_probability": "Xác suất lừa đảo",
            "risk": "Mức rủi ro",
            "scam_type": "Loại lừa đảo",
            "archetype": "Mẫu hành vi",
            "out_per_day": "Cuộc gọi đi mỗi ngày",
            "night_frac": "Tỷ lệ ban đêm",
        }
    )
    st.dataframe(display_alerts, use_container_width=True, hide_index=True)


predictions, source_name = load_predictions()
predictions = prepare_predictions(predictions)
metrics = load_json(METRICS_PATH, {})
importance = pd.DataFrame(load_json(IMPORTANCE_PATH, []))

with st.sidebar:
    st.title("Telecom Fraud")
    mode = st.radio(
        "Màn hình",
        ["1. Trình bày nhanh", "2. Giám sát trực tiếp", "3. Mô hình và dữ liệu", "4. Hadoop/YARN", "5. Hỏi và đáp"],
        index=0,
    )
    if st.button("Làm mới dữ liệu", use_container_width=True):
        st.cache_data.clear()
        st.rerun()
    st.caption("Kafka là đường vào. Spark là bộ xử lý. Random Forest là bộ quyết định. HDFS là kho lưu.")

st.title("Telecom Fraud Command Center")
st.caption("Phát hiện SIM có dấu hiệu lừa đảo từ metadata viễn thông")

if mode == "1. Trình bày nhanh":
    st.markdown(
        '<div class="story-callout"><strong>Câu mở đầu</strong><br>Hệ thống nhận hành vi SIM, học từ dữ liệu có nhãn, chấm điểm sự kiện mới, lưu kết quả vào HDFS và hiển thị cảnh báo trên dashboard.</div>',
        unsafe_allow_html=True,
    )
    st.subheader("Mục tiêu")
    st.write("Phát hiện các SIM có hành vi bất thường như gọi hàng loạt, gọi tới nhiều số lạ, hoạt động ban đêm hoặc liên kết bất thường với nhiều thiết bị.")
    st.subheader("Luồng hoạt động")
    render_flow()
    st.subheader("Ba con số cần nhớ")
    summary = st.columns(3)
    summary[0].metric("Số đặc trưng", "54")
    summary[1].metric("Số cây Random Forest", "120")
    summary[2].metric("PR-AUC tập kiểm tra", f"{float(metrics.get('area_under_pr', 0)):.4f}")
    st.subheader("Kết quả và giới hạn")
    render_metrics(metrics)
    st.info("Độ bao phủ lừa đảo hiện khoảng 59%. Các cảnh báo chính xác, nhưng vẫn còn trường hợp bị bỏ sót. Đây là lý do cần tối ưu ngưỡng và bổ sung nhãn thực tế.")
    st.subheader("Trình tự nói trong 3 phút")
    st.markdown(
        """
        1. Nêu bài toán và lý do phân tích hành vi SIM.
        2. Đi từ dữ liệu qua Kafka, Spark, Random Forest đến HDFS và giao diện.
        3. Giải thích X là đặc trưng, y là nhãn, nhãn không nằm trong vector đầu vào.
        4. Nêu PR-AUC, độ chính xác cảnh báo, độ bao phủ và ý nghĩa của trường hợp bỏ sót lừa đảo.
        5. Chốt giới hạn hiện tại là Spark Streaming chạy cục bộ, HDFS/YARN chạy Docker.
        """
    )
    st.markdown(
        '<div class="story-callout"><strong>Câu chốt</strong><br>Kafka là đường vào, Spark là bộ xử lý, Random Forest là bộ quyết định, HDFS là kho lưu và dashboard là lớp trình bày.</div>',
        unsafe_allow_html=True,
    )

elif mode == "2. Giám sát trực tiếp":
    render_live(predictions, source_name, metrics)

elif mode == "3. Mô hình và dữ liệu":
    st.subheader("Dữ liệu và cách chuẩn bị")
    st.write("RingFence-CDR-IN có 19.744 SIM. Mô hình dùng 54 đặc trưng số. Các cột ID, nhãn và thông tin hậu nghiệm bị loại để tránh rò rỉ dữ liệu.")
    data_columns = st.columns(4)
    data_columns[0].metric("Bản ghi huấn luyện", f"{int(metrics.get('train_records', 0)):,}")
    data_columns[1].metric("Bản ghi kiểm tra", f"{int(metrics.get('test_records', 0)):,}")
    data_columns[2].metric("Số đặc trưng", f"{int(metrics.get('feature_count', 0))}")
    data_columns[3].metric("Trọng số lớp lừa đảo", f"{float(metrics.get('positive_class_weight', 0)):.2f}")
    st.subheader("Tham số Random Forest và mục đích")
    st.code(
        """numTrees=120
maxDepth=10
minInstancesPerNode=2
featureSubsetStrategy="sqrt"
seed=42
weightCol="class_weight"""
    )
    parameter_table = pd.DataFrame(
        [
            ["numTrees", "120", "Số cây quyết định. Tăng giá trị giúp kết quả ổn định hơn nhưng tốn thời gian và bộ nhớ hơn."],
            ["maxDepth", "10", "Độ sâu tối đa của cây. Giá trị lớn học được quy luật phức tạp hơn nhưng dễ quá khớp."],
            ["minInstancesPerNode", "2", "Số bản ghi tối thiểu tại mỗi nút. Tăng giá trị giúp cây đơn giản hơn."],
            ["featureSubsetStrategy", "sqrt", "Mỗi lần chia nút chỉ thử một phần đặc trưng, giúp các cây trong rừng đa dạng hơn."],
            ["seed", "42", "Hạt giống ngẫu nhiên để các lần chạy có thể tái lập kết quả."],
            ["weightCol", "class_weight", "Cột tăng trọng số cho lớp lừa đảo vì dữ liệu lừa đảo ít hơn nhiều lớp bình thường."],
        ],
        columns=["Tham số", "Giá trị", "Mục đích"],
    )
    st.dataframe(parameter_table, use_container_width=True, hide_index=True)
    st.subheader("Chỉ số trên tập kiểm tra")
    render_metrics(metrics)
    left, right = st.columns(2)
    with left:
        confusion = pd.DataFrame(
            [
                [metrics.get("true_negative", 0), metrics.get("false_positive", 0)],
                [metrics.get("false_negative", 0), metrics.get("true_positive", 0)],
            ],
            index=["Thực tế bình thường", "Thực tế lừa đảo"],
            columns=["Dự đoán bình thường", "Dự đoán lừa đảo"],
        )
        st.subheader("Ma trận nhầm lẫn")
        st.dataframe(confusion, use_container_width=True)
    with right:
        if not importance.empty:
            top = importance.head(12).sort_values("importance")
            fig = px.bar(top, x="importance", y="feature", orientation="h", title="Mức độ quan trọng của đặc trưng")
            fig.update_layout(height=380)
            st.plotly_chart(fig, use_container_width=True)

elif mode == "4. Hadoop/YARN":
    st.subheader("Hadoop full stack")
    st.write("HDFS lưu dữ liệu. YARN quản lý tài nguyên và container. Spark Streaming hiện chạy cục bộ trên Windows và lưu kết quả vào HDFS.")
    st.subheader("Sơ đồ di chuyển dữ liệu")
    render_flow()
    statuses = infrastructure_status()
    rows = [{"Thành phần": name, "Trạng thái": value["state"], "Chi tiết": value["detail"]} for name, value in statuses.items()]
    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
    links = pd.DataFrame(
        [
            ["NameNode", "http://localhost:9870", "Metadata HDFS"],
            ["ResourceManager", "http://localhost:8088", "Bộ điều phối YARN"],
            ["NodeManager", "http://localhost:8042", "Bộ thực thi container"],
            ["JobHistoryServer", "http://localhost:19888", "Lịch sử MapReduce"],
        ],
        columns=["Service", "URL", "Vai trò"],
    )
    st.dataframe(links, use_container_width=True, hide_index=True)
    st.subheader("Đường dẫn HDFS")
    st.code("/telecom/predictions\n/telecom/checkpoints\n/telecom/mapreduce-input.txt\n/telecom/mapreduce-output")
    st.warning("Job MapReduce đã submit tới YARN nhưng image NodeManager còn lỗi mapreduce_shuffle. Vì vậy phần control plane chạy được, task MapReduce cần hoàn thiện image shuffle.")

else:
    st.subheader("Hỏi và đáp nhanh")
    questions = {
        "Nhãn có được đưa vào đặc trưng không?": "Không. Nhãn vẫn dùng làm y khi huấn luyện và đánh giá, nhưng bị loại khỏi vector đặc trưng để tránh rò rỉ dữ liệu.",
        "Độ chính xác cảnh báo và độ bao phủ khác nhau thế nào?": "Độ chính xác cảnh báo cho biết cảnh báo đúng bao nhiêu. Độ bao phủ cho biết bắt được bao nhiêu trường hợp lừa đảo thật. Bài toán này cần theo dõi cả hai.",
        "Vì sao dùng trọng số lớp?": "Lừa đảo ít hơn nhiều so với SIM bình thường. Trọng số lớp khoảng 26,9 giúp lớp lừa đảo có ảnh hưởng đủ lớn khi huấn luyện.",
        "Kafka làm gì?": "Kafka nhận và giữ các sự kiện mới trong chủ đề cdr-events để Spark đọc liên tục.",
        "HDFS làm gì?": "HDFS lưu lịch sử dự đoán và dữ liệu lớn theo các block trên DataNode.",
        "YARN làm gì?": "YARN phân phối CPU, RAM và container cho các job Hadoop.",
        "Spark đã chạy trên YARN chưa?": "Chưa. Spark Streaming hiện chạy cục bộ trên Windows. HDFS và YARN chạy bằng Docker.",
        "Giới hạn hiện tại là gì?": "Độ bao phủ lừa đảo khoảng 59%, dữ liệu là dữ liệu tổng hợp và tác vụ MapReduce còn vướng dịch vụ trộn dữ liệu của image NodeManager.",
    }
    for question, answer in questions.items():
        with st.expander(question):
            st.write(answer)

