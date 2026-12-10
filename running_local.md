# Chạy backend và Streamlit trên Windows

FastAPI và Streamlit chạy trên máy bạn. Backend đọc PostgreSQL trên máy chủ `32.236.174.200` qua SSH. Frontend gọi FastAPI tại `http://127.0.0.1:8000`.

## Chuẩn bị một lần

Cần Git Bash, Python 3.11, khóa SSH `project-TTTH.pem` trong thư mục Downloads và mật khẩu PostgreSQL của tài khoản `kol_readonly`.

Trong Git Bash, mở thư mục dự án và cài thư viện:

```bash
cd /c/Hoc/He_thong_danh_gia_KOL
[ -f .venv-backend/Scripts/python.exe ] || py -3.11 -m venv .venv-backend
./.venv-backend/Scripts/python.exe -m pip install -r backend/requirements.txt -r ui/requirements.txt
```

Nếu chưa có `backend/.env.remote`, tạo từ file mẫu. Nếu đã có, giữ lại mật khẩu và API key đang dùng.

```bash
[ -f backend/.env.remote ] || cp backend/.env.remote.example backend/.env.remote
notepad.exe backend/.env.remote
```

Kiểm tra `DATABASE_URL` trỏ tới cổng local `15432`. Thay `REPLACE_ME` bằng mật khẩu PostgreSQL. Nếu mật khẩu có ký tự dành riêng trong URL, mã hóa chúng, ví dụ `@` thành `%40` và `#` thành `%23`.

```dotenv
DATABASE_URL=postgresql://kol_readonly:REPLACE_ME@127.0.0.1:15432/kol?sslmode=prefer&connect_timeout=5
```

Để hiện ảnh đại diện kênh YouTube, cấu hình thêm `YOUTUBE_API_KEY` trong cùng file. Git bỏ qua `backend/.env.remote`. Khóa `.pem` chỉ dùng trong lệnh SSH.

## Cửa sổ 1 — Mở đường hầm SSH

```bash
ssh -i "$HOME/Downloads/project-TTTH.pem" -o ExitOnForwardFailure=yes \
  -N -L 127.0.0.1:15432:127.0.0.1:5432 ubuntu@32.236.174.200
```

Giữ cửa sổ này mở. SSH chuyển kết nối từ `15432` trên máy bạn tới `5432` trên máy chủ. Với `-N`, cửa sổ thường im lặng khi tunnel đang chạy. Nếu tunnel đã mở, dùng lại cửa sổ hiện có.

## Cửa sổ 2 — Chạy FastAPI

```bash
cd /c/Hoc/He_thong_danh_gia_KOL
env -u DATABASE_URL ./.venv-backend/Scripts/python.exe -m uvicorn backend.app.main:app \
  --env-file backend/.env.remote --host 127.0.0.1 --port 8000 \
  --reload --reload-dir backend
```

`env -u DATABASE_URL` giúp Uvicorn lấy URL từ profile đã chọn. `--reload` tự nạp lại code backend khi sửa file Python. Sau khi đổi nội dung `.env.remote`, dừng rồi chạy lại lệnh để nạp cấu hình mới.

- Mở [API health](http://127.0.0.1:8000/api/v1/health). Kết quả `{"status":"ok"}` xác nhận đã kết nối PostgreSQL.
- Mở [Swagger](http://127.0.0.1:8000/docs) để xem các endpoint.

## Cửa sổ 3 — Chạy Streamlit

```bash
cd /c/Hoc/He_thong_danh_gia_KOL
export KOL_API_URL='http://127.0.0.1:8000'
./.venv-backend/Scripts/python.exe -m streamlit run ui/app.py \
  --server.address 127.0.0.1 --server.port 8501
```

Mở [dashboard KOL](http://127.0.0.1:8501). Nếu Streamlit đã chạy, chỉ cần tải lại trang sau khi FastAPI hoạt động.

## Dừng hoặc xử lý lỗi

- **Chỉ khởi động lại backend:** nhấn `Ctrl+C` ở cửa sổ 2, chạy lại lệnh FastAPI rồi tải lại dashboard. Giữ SSH và Streamlit mở.
- **Dừng cả phiên:** nhấn `Ctrl+C` ở cửa sổ Streamlit, FastAPI và SSH.
- **API health trả `503`:** kiểm tra SSH tunnel còn mở, `DATABASE_URL` dùng `127.0.0.1:15432` và mật khẩu `kol_readonly` chính xác.
- **Báo cổng đang được sử dụng:** dùng `netstat -ano` để kiểm tra `8000`, `8501` hoặc `15432`. Mỗi cổng chỉ cần một tiến trình tương ứng. Nếu cổng PostgreSQL local `5432` đang bận, vẫn có thể dùng `15432` cho tunnel như trên.
