# HƯỚNG DẪN CHẠY TRÊN WINDOWS — 1 FILE DUY NHẤT

> Chuyển từ Ubuntu VM sang chạy trực tiếp trên Windows. Dùng **PowerShell**
> cho hầu hết lệnh. Một vài chỗ cần **Git Bash** (do dùng file `.sh`) — đã
> ghi chú rõ.

**Tiến độ của bạn:** đã hiểu tới Bước 4.1 (tumbling window) trên Ubuntu.
Giờ làm lại từ Bước 0 trên Windows (Docker/Java/Python cần cài lại vì môi
trường khác hẳn).

---

## Bước 0: Cài đặt môi trường trên Windows

### 0.1. Docker Desktop

Tải và cài: https://www.docker.com/products/docker-desktop/

**Lưu ý quan trọng:** khi cài, chọn **"Use WSL 2 instead of Hyper-V"** (mặc
định trên Windows 10/11 bản mới) — nhẹ hơn, ổn định hơn.

Sau khi cài xong, mở Docker Desktop lên, đợi icon con cá voi ở khay hệ thống
chuyển sang trạng thái "running" (không còn animation loading).

Kiểm tra bằng PowerShell:
```powershell
docker --version
docker compose version
docker ps
```
Cả 3 lệnh phải chạy không lỗi.

### 0.2. Git for Windows (để có Git Bash — cần cho file `.sh`)

Tải: https://git-scm.com/download/win — cài mặc định (Next, Next, Next là
được). Sau khi cài xong, bạn sẽ có thêm chương trình **"Git Bash"** trong
Start Menu — dùng cái này để chạy file `.sh`.

### 0.3. Python

Tải: https://www.python.org/downloads/ (bản 3.10 hoặc 3.11 đều được).

⚠️ **Khi cài, PHẢI tick chọn "Add python.exe to PATH"** ở màn hình đầu tiên
của trình cài đặt — nếu quên, các lệnh `python` sau này sẽ báo "not
recognized".

Kiểm tra (PowerShell):
```powershell
python --version
pip --version
```

### 0.4. Java 11 (bắt buộc cho Spark)

Tải OpenJDK 11 (bản Temurin, miễn phí): https://adoptium.net/temurin/releases/?version=11

Chọn: Operating System = Windows, Architecture = x64, Package Type = JDK,
Version = 11 → tải file `.msi` → cài bình thường (Next, Next...).

Kiểm tra (**mở PowerShell MỚI** sau khi cài, để nạp lại biến môi trường):
```powershell
java -version
```
Phải ra `openjdk version "11...`.

### 0.5. Kiểm tra tài nguyên máy

```powershell
# Xem RAM
Get-CimInstance Win32_PhysicalMemory | Measure-Object -Property Capacity -Sum | ForEach-Object { "{0:N2} GB" -f ($_.Sum / 1GB) }

# Xem dung lượng ổ đĩa
Get-PSDrive C
```

---

## Bước 1: Tải project + dựng cụm Kafka

Giải nén file `streaming-project.zip` vào 1 thư mục, ví dụ:
`C:\Users\<ten_ban>\Desktop\streaming-project`

Mở PowerShell, di chuyển vào thư mục đó:
```powershell
cd C:\Users\<ten_ban>\Desktop\streaming-project
docker compose up -d
```

Đợi ~20-30 giây, kiểm tra:
```powershell
docker compose ps
```
Phải thấy `kafka` (healthy), `schema-registry`, `kafdrop` đều `Up`.

Mở trình duyệt: `http://localhost:9000` (Kafdrop) để xem UI Kafka.

---

## Bước 2: Tạo topic (cần Git Bash vì file `.sh`)

Mở **Git Bash** (không phải PowerShell) — tìm trong Start Menu.

Trong Git Bash, di chuyển tới thư mục project (chú ý cú pháp path khác
PowerShell — dùng `/c/Users/...` thay vì `C:\Users\...`):
```bash
cd /c/Users/<ten_ban>/Desktop/streaming-project
bash scripts/init-topics.sh
```

Kiểm tra (quay lại PowerShell hoặc vẫn ở Git Bash đều được):
```bash
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

---

## Bước 3: Producer + so sánh partition strategy

### 3.1. Setup venv (PowerShell)

```powershell
cd producer
python -m venv venv
```

**Activate venv trên Windows PowerShell:**
```powershell
.\venv\Scripts\Activate.ps1
```

⚠️ **Nếu gặp lỗi** kiểu `"...cannot be loaded because running scripts is
disabled..."`, chạy lệnh sau (chỉ cần 1 lần, cho phép chạy script trong
phiên PowerShell hiện tại):
```powershell
Set-ExecutionPolicy -ExecutionPolicy RemoteSigned -Scope CurrentUser
```
Rồi thử `.\venv\Scripts\Activate.ps1` lại. Nếu vẫn không được, dùng Command
Prompt (cmd) thay vì PowerShell:
```cmd
venv\Scripts\activate.bat
```

Sau khi activate thành công, đầu dòng lệnh hiện `(venv)`.

**Cài thư viện:**
```powershell
pip install kafka-python==2.0.2 faker==24.4.0
```

### 3.2. Chạy thử producer

```powershell
python clickstream_producer.py --topic clickstream-events --mode no-key --rate 100
```
`Ctrl+C` để dừng.

### 3.3. So sánh partition strategy

Mở 2 cửa sổ PowerShell riêng (cùng activate venv `producer` ở mỗi cửa sổ):
```powershell
# Cua so A
python clickstream_producer.py --topic clickstream-no-key --mode no-key --rate 200 --duration 60

# Cua so B
python clickstream_producer.py --topic clickstream-with-key --mode with-key --rate 200 --duration 60
```

Đo kết quả:
```powershell
python check_partition_skew.py --topic clickstream-no-key
python check_partition_skew.py --topic clickstream-with-key
```

---

## Bước 4.1: Spark — Tumbling Window

### 4.1.1. Setup venv riêng cho Spark

Mở cửa sổ PowerShell mới:
```powershell
cd C:\Users\<ten_ban>\Desktop\streaming-project\spark_jobs
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install pyspark==3.5.1
```

### 4.1.2. Cài thêm `winutils.exe` — BẮT BUỘC riêng cho Windows

PySpark trên Windows cần file `winutils.exe` (giả lập một phần hành vi
Hadoop) — Linux/Mac không cần bước này, đây là điểm khác biệt riêng của
Windows.

1. Tạo thư mục: `C:\hadoop\bin`
2. Tải file `winutils.exe` phù hợp Hadoop 3.x tại:
   https://github.com/cdarlint/winutils (chọn thư mục `hadoop-3.3.x/bin`,
   tải `winutils.exe` và `hadoop.dll`)
3. Copy cả 2 file vào `C:\hadoop\bin`
4. Đặt biến môi trường (PowerShell — chỉ áp dụng cho phiên hiện tại):
   ```powershell
   $env:HADOOP_HOME = "C:\hadoop"
   $env:PATH += ";C:\hadoop\bin"
   ```
   Để áp dụng **vĩnh viễn** (không phải gõ lại mỗi lần mở PowerShell mới):
   mở "Edit environment variables for your account" (gõ vào Windows
   Search) → New → `HADOOP_HOME` = `C:\hadoop` → OK, rồi thêm
   `C:\hadoop\bin` vào biến `Path`.

**Nếu bỏ qua bước này:** Spark job vẫn chạy được và in kết quả ra console
bình thường, nhưng có thể gặp lỗi/warning khi Spark cố ghi file checkpoint
tạm — nếu chỉ dùng `format("console")` như trong dự án này, thường vẫn
chạy ổn dù thiếu winutils, nhưng nên cài để tránh lỗi khó đoán.

### 4.1.3. Chạy

Mở 2 cửa sổ PowerShell:

**Cửa sổ A** (venv `producer`):
```powershell
cd C:\Users\<ten_ban>\Desktop\streaming-project\producer
.\venv\Scripts\Activate.ps1
python clickstream_producer.py --topic clickstream-events --mode no-key --rate 50
```

**Cửa sổ B** (venv `spark_jobs`):
```powershell
cd C:\Users\<ten_ban>\Desktop\streaming-project\spark_jobs
.\venv\Scripts\Activate.ps1
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 window_comparison_job.py --topic clickstream-events --window-type tumbling --window-size "1 minute" --watermark "30 seconds"
```

⚠️ Trên Windows, lệnh nhiều dòng nối bằng `\` (như trên Linux/Mac) **không
hoạt động** trong PowerShell — phải viết **liền 1 dòng** như trên, hoặc
dùng dấu backtick `` ` `` cuối dòng nếu muốn xuống dòng:
```powershell
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 `
  window_comparison_job.py --topic clickstream-events `
  --window-type tumbling --window-size "1 minute" --watermark "30 seconds"
```

Lần đầu chạy sẽ tải connector Kafka từ Maven (~1-2 phút). Kết quả tự ghi
vào `spark_jobs\output\tumbling_results.csv`.

`Ctrl+C` để dừng khi đã đủ dữ liệu (streaming job chạy vô hạn, đây là bình
thường, không phải lỗi).

---

## Bước 4.2: Sliding Window

Vẫn Cửa sổ B (venv `spark_jobs`):
```powershell
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 window_comparison_job.py --topic clickstream-events --window-type sliding --window-size "2 minutes" --slide-interval "1 minute" --watermark "30 seconds"
```
Chạy ít nhất 3 phút, `Ctrl+C` để dừng. Kết quả tự ghi
`spark_jobs\output\sliding_results.csv`.

---

## Bước 4.3: Session Window

```powershell
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 window_comparison_job.py --topic clickstream-events --window-type session --session-gap "30 seconds" --watermark "30 seconds"
```
Chạy ít nhất 2-3 phút, `Ctrl+C` để dừng.

---

## Bước 5: Watermarking với Late Data

Giữ Cửa sổ A (producer) và Cửa sổ B (Spark, dùng lại lệnh tumbling ở Bước
4.1) đang chạy. Mở thêm **Cửa sổ C**:
```powershell
cd C:\Users\<ten_ban>\Desktop\streaming-project\producer
.\venv\Scripts\Activate.ps1
python late_event_producer.py --topic clickstream-events --rate 10 --late-probability 0.5 --late-seconds-min 10 --late-seconds-max 90 --duration 120
```

---

## Bước 6: JSON vs Avro

Mở cửa sổ PowerShell mới:
```powershell
cd C:\Users\<ten_ban>\Desktop\streaming-project\serialization
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install fastavro==1.9.4 requests==2.31.0 faker==24.4.0
python json_vs_avro_benchmark.py --sample-size 5000
```

---

## Bước 7: Schema Registry + Schema Evolution

Vẫn venv `serialization`:
```powershell
python schema_evolution_test.py
```
Mở trình duyệt: `http://localhost:8081/subjects/clickstream-avro-value/versions`

---

## Bước 8: Monitoring (Prometheus + Grafana)

```powershell
cd C:\Users\<ten_ban>\Desktop\streaming-project
docker compose up -d
docker compose ps
```
Mở `http://localhost:3000` (Grafana).

Chạy consumer để có số liệu lag:
```powershell
cd producer
.\venv\Scripts\Activate.ps1
python consumer_group_demo.py --topic clickstream-events --group-id demo-group --instance-name consumer-A
```

---

## Bước 9: Test khả năng chịu lỗi

Mở 2 cửa sổ PowerShell (cùng venv `producer`):
```powershell
# Cua so 1
python consumer_group_demo.py --topic clickstream-events --group-id demo-group --instance-name consumer-A

# Cua so 2
python consumer_group_demo.py --topic clickstream-events --group-id demo-group --instance-name consumer-B
```
`Ctrl+C` ở Cửa sổ 2 → quan sát Cửa sổ 1 in ra dòng rebalance → xem Grafana.

---

## Bước 10: Production-readiness (Makefile, .env, CI/CD, test, docs)

Trên Windows, các lệnh `make ...` KHÔNG chạy trực tiếp trong PowerShell (Make
không có sẵn trên Windows). Có 2 lựa chọn:

**Cách 1 (khuyến nghị — không cần cài gì thêm):** chạy thẳng lệnh Python/Docker
bên trong từng target của `Makefile`, ví dụ thay vì `make test`:
```powershell
cd tests
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
pytest -v
```

**Cách 2:** cài Make cho Windows qua Chocolatey (`choco install make`), sau đó
dùng **Git Bash** (không phải PowerShell) để chạy `make test`, `make up`, v.v.
— vì Makefile dùng cú pháp bash (`. venv/bin/activate`).

`.env`:
```powershell
Copy-Item .env.example .env
```

---

## Bước 11: Sink + Backend API

```powershell
# 11.1. Nạp CSV vào SQLite
cd C:\Users\<ten_ban>\Desktop\streaming-project\sink
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
python load_results_to_db.py

# 11.2. Chạy API (mở cửa sổ PowerShell mới)
cd C:\Users\<ten_ban>\Desktop\streaming-project\api
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
uvicorn main:app --reload --port 8000
```
Mở trình duyệt: `http://localhost:8000/docs`

---

## Bước 12: ML Anomaly Detection

```powershell
cd C:\Users\<ten_ban>\Desktop\streaming-project\ml
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
python anomaly_detector.py --input ..\spark_jobs\output\tumbling_results.csv
```
Sau đó chạy lại `python ..\sink\load_results_to_db.py` để API `/anomalies`
có dữ liệu mới.

---

## Bước 13: Báo cáo tổng hợp

```powershell
cd C:\Users\<ten_ban>\Desktop\streaming-project
python scripts\generate_report.py
```
Ra file `REPORT.md` ở thư mục gốc — mở bằng bất kỳ trình đọc Markdown nào
(VS Code, Typora, hoặc xem thẳng trên GitHub sau khi push).

---

## 📋 Bảng khác biệt chính so với Ubuntu (tra cứu nhanh)

| Việc cần làm | Ubuntu (bash) | Windows (PowerShell) |
|---|---|---|
| Activate venv | `source venv/bin/activate` | `.\venv\Scripts\Activate.ps1` |
| Nối lệnh nhiều dòng | `\` cuối dòng | `` ` `` (backtick) cuối dòng, hoặc viết 1 dòng |
| Chạy file `.sh` | `bash scripts/init-topics.sh` | Dùng **Git Bash**, không dùng PowerShell |
| Package manager cài phần mềm | `apt install` | Tải installer `.exe`/`.msi` từ web |
| Biến môi trường tạm | `export X=1` | `$env:X = "1"` |
| Cần thêm gì riêng cho Spark | Không cần | **`winutils.exe`** (Bước 4.1.2) |
| Lệnh `make ...` | Chạy thẳng | Không có sẵn — chạy lệnh Python/Docker bên trong Makefile bằng tay, hoặc cài Make qua Chocolatey + dùng Git Bash |

---

## 🎉 Xong hết → xem `README.md` (phần Checklist Demo/Deploy)
