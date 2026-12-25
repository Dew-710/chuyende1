# Telecom Fraud Streaming

Hệ thống phát hiện SIM/cuộc gọi có dấu hiệu lừa đảo từ dữ liệu CDR, sử dụng Kafka, HDFS, Spark Structured Streaming và Spark MLlib Random Forest.

## Dataset

- RingFence-CDR-IN: https://huggingface.co/datasets/praviveek/ringfence-cdr-in
- Kaggle mirror: https://www.kaggle.com/datasets/praviveek/ringfence-cdr-in
- Giấy phép: CC BY-SA 4.0

Hai bảng nhỏ dùng để huấn luyện (`features_sim` và `labels`) được tải bằng script. Bảng CDR thô 178 MB là tùy chọn.

## Chạy nhanh trên Windows

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
.\.venv\Scripts\python scripts\download_dataset.py
.\.venv\Scripts\python -m fraud_detection.train
.\.venv\Scripts\python -m streamlit run dashboard\app.py
```

Mở http://localhost:8501. Đây là frontend hợp nhất cho toàn bộ project. Sidebar có năm màn hình theo thứ tự trình bày.

- **Trình bày nhanh** chứa câu mở đầu, mục tiêu, sơ đồ luồng, chỉ số và câu chốt.
- **Giám sát live** chứa sự kiện Kafka/Spark, cảnh báo và biểu đồ rủi ro.
- **Mô hình và dữ liệu** chứa train/test, feature, tham số Random Forest và confusion matrix.
- **Hadoop/YARN** chứa trạng thái NameNode, DataNode, ResourceManager, NodeManager và JobHistoryServer.
- **Q&A** chứa câu trả lời ngắn cho các câu hỏi thường gặp.

Sau khi huấn luyện, frontend đọc kết quả test thật từ `data/output/batch_predictions`. Khi có output streaming, frontend ưu tiên nguồn `Kafka + Spark Streaming`.

Để mô phỏng dữ liệu mới đến liên tục mà không cần Kafka:

```powershell
.\.venv\Scripts\python -m fraud_detection.local_stream --interval 0.5 --batch-size 100
```

## Chạy Hadoop full stack

1. Bật Docker Desktop.
2. Cài dependencies và huấn luyện model bằng lệnh ở phần trên.
3. Khởi động hạ tầng:

```powershell
docker compose up -d kafka namenode datanode resourcemanager nodemanager historyserver
```

Các thành phần Hadoop:

- NameNode: quản lý metadata HDFS, UI `http://localhost:9870`.
- DataNode: lưu block dữ liệu HDFS.
- ResourceManager: điều phối tài nguyên YARN, UI `http://localhost:8088`.
- NodeManager: thực thi container YARN, UI `http://localhost:8042`.
- JobHistoryServer: lịch sử job MapReduce, UI `http://localhost:19888`.

Kiểm tra toàn bộ cluster:

```powershell
.\scripts\check_hadoop.ps1
```

Thử submit một job MapReduce `wordcount` qua YARN:

```powershell
.\scripts\run_wordcount.ps1
```

Lưu ý: YARN application được submit, nhưng image NodeManager hiện tại còn lỗi đăng ký `mapreduce_shuffle` khi chạy task. HDFS/YARN control plane vẫn hoạt động; muốn MapReduce chạy hoàn chỉnh cần dùng image Hadoop có shuffle service được tích hợp hoặc tự build image NodeManager.

4. Mở hai terminal:

```powershell
.\.venv\Scripts\python -m fraud_detection.kafka_producer --interval 0.05
```

```powershell
.\scripts\submit_stream.ps1
```

5. Chạy dashboard:

```powershell
.\.venv\Scripts\python -m streamlit run dashboard\app.py
```

6. Trên Windows + Docker Desktop, lưu batch streaming mới nhất vào HDFS:

```powershell
.\scripts\archive_to_hdfs.ps1
```

Trên Linux hoặc khi Spark chạy cùng Docker network, có thể đặt `HDFS_OUTPUT_URI=hdfs://namenode:9000/telecom/predictions` để Spark ghi trực tiếp.

Kafka UI/API: `localhost:29092`; HDFS NameNode UI: http://localhost:9870; YARN UI: http://localhost:8088.

Project hiện đã có **Hadoop HDFS + YARN + MapReduce services**. Spark Streaming vẫn chạy local trên Windows rồi ghi JSON/archive vào HDFS. Để chạy Spark on YARN thực sự, cần đóng gói Spark runtime vào image client/worker của cluster; đó là một lớp triển khai khác với việc bật Hadoop YARN.

## Cấu trúc

```text
fraud_detection/         Mã huấn luyện, producer và streaming job
dashboard/               Dashboard Streamlit
scripts/                 Tải dữ liệu và lệnh chạy
tests/                   Kiểm thử logic thuần Python
data/raw/                Dataset Parquet
data/output/             Dự đoán batch/stream
artifacts/               Model và metrics
docker-compose.yml       Kafka KRaft và HDFS
```

## Luồng xử lý

```text
RingFence Parquet -> Spark MLlib training -> Random Forest model
Feature events -> Kafka -> Spark Structured Streaming -> JSON/HDFS -> Dashboard
```

`cdr_truth` không được dùng làm feature vì đây là ground truth giải thích cách dữ liệu tổng hợp được sinh ra.

"# chuyende1" 
