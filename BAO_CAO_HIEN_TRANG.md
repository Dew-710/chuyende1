# BÁO CÁO HIỆN TRẠNG ĐỀ TÀI

## 1. Tên đề tài

**Xây dựng hệ thống phân tích luồng dữ liệu viễn thông và phát hiện giao dịch/cuộc gọi lừa đảo thời gian thực dựa trên kiến trúc Hadoop.**

## 2. Yêu cầu được ghi nhận

- Xử lý dữ liệu theo luồng và phát hiện gian lận theo thời gian thực.
- Công nghệ định hướng: Kafka, HDFS, Spark và Spark MLlib.
- Mô hình dự kiến: Random Forest.
- Đối tượng phát hiện: cuộc gọi rác, cuộc gọi có dấu hiệu lừa đảo hoặc giao dịch bất thường.
- Kết quả hiển thị qua dashboard thời gian thực.

## 3. Những việc đã thực hiện

1. Đọc và chuẩn hóa yêu cầu từ ảnh mô tả đề tài.
2. Kiểm tra thư mục làm việc `C:\Users\dew\Chuyende1`.
3. Xây dựng project Python hoàn chỉnh trong `C:\Users\dew\Chuyende1`.
4. Khảo sát các nguồn dữ liệu công khai phù hợp với bài toán phát hiện lừa đảo viễn thông.
5. Chọn **RingFence-CDR-IN** làm dataset chính vì có dữ liệu CDR, nhãn scam và quy mô phù hợp để minh họa pipeline Hadoop/Spark.
6. Xác định một nguồn dữ liệu bổ sung từ FTC để mô phỏng luồng khiếu nại robocall cập nhật thường xuyên.
7. Tải hai bảng Parquet chính thức `features_sim` và `labels` của RingFence-CDR-IN.
8. Xây pipeline Spark MLlib gồm Imputer, VectorAssembler và Random Forest 120 cây, có class weighting.
9. Huấn luyện trên 6.002 SIM và đánh giá trên test split 7.955 SIM với 54 đặc trưng.
10. Xây Kafka producer, Spark Structured Streaming job, Docker Compose Kafka KRaft và HDFS NameNode/DataNode.
11. Xây dashboard Streamlit gồm tổng quan, cảnh báo, hiệu năng mô hình, feature importance và confusion matrix.
12. Chạy thử Kafka -> Spark MLlib -> JSON với 100 sự kiện và archive kết quả vào HDFS.
13. Kiểm tra giao diện desktop/mobile và chạy kiểm thử tự động.
14. Bổ sung Hadoop YARN gồm ResourceManager, NodeManager và JobHistoryServer; xác nhận NodeManager `RUNNING` và queue `default` `RUNNING`.

## 4. Dataset đề xuất

### Dataset chính: RingFence-CDR-IN

- Hugging Face: https://huggingface.co/datasets/praviveek/ringfence-cdr-in
- Kaggle mirror: https://www.kaggle.com/datasets/praviveek/ringfence-cdr-in
- Mã nguồn bộ sinh dữ liệu: https://github.com/21pravi/ringfence
- Giấy phép: CC BY-SA 4.0.
- Loại dữ liệu: dữ liệu viễn thông tổng hợp, không chứa dữ liệu cá nhân thật.
- Quy mô công bố: 19.744 SIM, 8.517.517 cuộc gọi trong 28 ngày, 39 nhóm lừa đảo và 187 phiên nạn nhân.
- Các bảng quan trọng: `cdr`, `subscribers`, `daily_usage`, `labels`, `features_sim`, `victim_sessions` và `cdr_truth`.
- Nhãn mục tiêu phù hợp cho Random Forest: `label_scam` trong bảng `labels`.

Dataset này phù hợp hơn dữ liệu gian lận giao dịch thẻ vì trực tiếp mô tả metadata cuộc gọi, hành vi SIM, mạng lưới liên lạc và nhãn cuộc gọi lừa đảo. Dữ liệu là tổng hợp nên kết quả chỉ có ý nghĩa xây dựng, kiểm thử và trình diễn, không được diễn giải thành kết luận về người dùng hay địa phương thực tế.

### Dataset bổ sung: FTC Do Not Call/Robocall Complaints

- Trang dữ liệu: https://www.ftc.gov/policy-notices/open-government/data-sets/do-not-call-data
- API: https://api.ftc.gov/v0/dnc-complaints

Nguồn FTC có các khiếu nại về cuộc gọi không mong muốn/robocall và được cập nhật thường xuyên. Tuy nhiên, nội dung là báo cáo của người dùng chưa được xác minh, vì vậy chỉ nên dùng để mô phỏng dữ liệu streaming hoặc đối chiếu xu hướng, không dùng trực tiếp làm nhãn gian lận chuẩn.

## 5. Kiến trúc đề xuất cho giai đoạn triển khai

```text
Dataset/Simulator -> Kafka -> Spark Structured Streaming
                            -> Feature engineering
                            -> Spark MLlib Random Forest
                            -> HDFS (raw/processed/predictions)
                            -> Dashboard thời gian thực
```

- **Kafka:** nhận từng bản ghi CDR và tách topic dữ liệu đầu vào/cảnh báo.
- **HDFS:** lưu dữ liệu thô, dữ liệu đã xử lý và lịch sử dự đoán.
- **Spark Structured Streaming:** đọc Kafka, làm sạch, tạo đặc trưng theo cửa sổ thời gian và suy luận mô hình.
- **Spark MLlib Random Forest:** phân loại SIM/cuộc gọi thành bình thường hoặc có dấu hiệu scam.
- **Dashboard:** hiển thị tổng lưu lượng, số cảnh báo, tỷ lệ nghi ngờ, loại scam và xu hướng theo thời gian.

## 6. Kết quả thực nghiệm

- PR-AUC: 0,999766.
- ROC-AUC: 0,999993.
- Accuracy: 0,987681.
- Precision lớp scam: 1,000000.
- Recall lớp scam: 0,589958.
- F1 lớp scam: 0,742105.
- Confusion matrix: TN = 7.716, FP = 0, FN = 98, TP = 141.
- Demo local: 1.000 sự kiện, 17 cảnh báo, 29 scam thực tế.
- Demo Kafka/Spark: 100 sự kiện, 2 cảnh báo; output JSON đã được archive vào `/telecom/predictions` trên HDFS.
- Hadoop full stack: HDFS + YARN services đã khởi động và có thể truy cập qua NameNode UI, ResourceManager UI, NodeManager UI và JobHistoryServer UI.

Recall scam còn khoảng 59%, cho thấy ngưỡng mặc định 0,5 bỏ sót các scam ring evasive/low-and-slow dù khả năng xếp hạng của mô hình rất cao. Giai đoạn tiếp theo nên tối ưu threshold theo chi phí nghiệp vụ và bổ sung cửa sổ đặc trưng theo thời gian.

Job MapReduce mẫu đã submit thành công tới YARN (`application_...`) nhưng task chưa hoàn tất vì image `bde2020/hadoop-nodemanager` không đăng ký được auxiliary service `mapreduce_shuffle`; cần thay image hoặc custom entrypoint Hadoop để hoàn thiện shuffle service.

## 7. Kết luận

Project đã chạy được end-to-end trên Windows: dataset -> Spark MLlib Random Forest -> Kafka/Spark Streaming -> dashboard, đồng thời có Kafka và HDFS chạy bằng Docker Compose. Hướng dẫn vận hành nằm trong `README.md`; dashboard local chạy tại http://localhost:8501 và HDFS NameNode UI tại http://localhost:9870.
