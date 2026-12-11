# KOL Dashboard API

Read-only FastAPI service for the existing PostgreSQL schema. It does not write to Kafka or PostgreSQL.

```bash
python -m venv .venv-backend
source .venv-backend/Scripts/activate
pip install -r backend/requirements.txt
export DATABASE_URL='postgresql://kol_readonly:PASSWORD@127.0.0.1:5432/kol'
uvicorn backend.app.main:app --reload --port 8000
```

Open `http://127.0.0.1:8000/docs` for the interactive API documentation. Dashboard endpoints are under `/api/v1/dashboard`.

## Bảng xếp hạng KOL

Gọi `GET /api/v1/dashboard/kols?period=1440&sort=followers` để lấy Top 10 KOL có hoạt động trong 1 ngày, xếp theo số người theo dõi giảm dần.

| Tham số | Giá trị |
|---|---|
| `period` | `30` (mặc định), `1440` (1 ngày), `4320` (3 ngày), `10080` (7 ngày) |
| `topic` | `all` (mặc định), `football` (Bóng đá), `entertainment` (Giải trí) |
| `sort` | `engagement_score` (điểm tổng, mặc định), `total_events` (tổng số sự kiện), `followers` (người theo dõi) |
| `limit`, `offset` | Mặc định `10` và `0` |

`period_events` đếm các sự kiện khớp khoảng thời gian, nền tảng và chủ đề. Kiểu sắp xếp áp dụng cho các KOL đã lọc và dùng giá trị điểm tổng, tổng sự kiện đã tính điểm hoặc số người theo dõi hiện có trong `kol.kol_scores`. `total` là số KOL khớp bộ lọc trước khi phân trang.

Nút **Xem thêm** gọi riêng `GET /api/v1/dashboard/kols/top?page=2&page_size=15`. Endpoint này dùng cùng các bộ lọc và kiểu sắp xếp, giới hạn ở 100 KOL đầu tiên, và nhận `page_size` là `10`, `15` hoặc `50`. `page` bắt đầu từ `1`. Phản hồi gồm `items` (có `avatar_url`), `page`, `page_size`, `total` trong Top 100 và `total_pages`.

Top 100 trả ngay URL avatar đã có trong cache. Khi `avatars_pending=true`, Streamlit đọc kết quả tra ảnh qua `GET /api/v1/dashboard/kols/avatars?kol_id=…&kol_id=…`, tối đa 50 ID. Endpoint này chỉ đọc cache. Danh sách xếp hạng và chữ cái đại diện xuất hiện trong lúc ảnh còn thiếu đang được tra ở nền.

### KOL liên quan đến từ khóa

Bảng từ khóa dùng chung bộ lọc với KOL. `GET /api/v1/dashboard/keywords?period=4320&platform=youtube&kind=hashtag` trả hashtag nổi bật trên YouTube trong 3 ngày. `period` tính bằng phút (`30`, `1440`, `4320`, `10080`). `kind` nhận `all`, `hashtag` hoặc `keyword`.

Mọi mốc lọc đều đếm từ `social_events.created_at`. Mỗi bài đăng, bình luận hoặc trả lời đóng góp tối đa một lượt cho mỗi từ hay hashtag. Hashtag lấy từ hashtag và tag đã lưu. Từ trong nội dung được tách bằng bộ phân tích văn bản PostgreSQL và loại từ dừng chung. Với `topic=all`, `total_count` lấy tổng lũy kế nếu đã có trong dữ liệu do stream processor lưu. Với một chủ đề cụ thể, API trả `null` cho `total_count`. Chỉ số điểm cửa sổ của KOL dùng khoảng thời gian cấu hình trong stream processor.

Bấm vào một từ khóa hoặc hashtag trong Streamlit để mở Top 10 KOL liên quan theo nền tảng, chủ đề và thời gian hiện tại. Ví dụ gọi `GET /api/v1/dashboard/keywords/kols?keyword=highlight&period=1440&topic=football`. API đếm bài đăng, bình luận và trả lời khớp theo `kol_id`, xếp theo `matching_events` giảm dần rồi theo điểm tổng. Một bình luận hoặc trả lời có thể được ghi nhận cho KOL nhận tương tác. Với hashtag, API dò `hashtags` và `tags`. Với từ hoặc cụm từ, API tìm trong nội dung sự kiện.

API trả danh sách trước và tra avatar còn thiếu ở nền. Nếu tìm từ trong nội dung chậm, chủ bảng `kol.social_events` có thể chạy [script tạo index GIN](sql/keyword_search_index.sql) trên PostgreSQL bằng `psql` ở chế độ autocommit. Lệnh `CREATE INDEX CONCURRENTLY` cần chạy ngoài transaction. Tài khoản `kol_readonly` của FastAPI chỉ dùng để đọc dữ liệu.

### Cập nhật PostgreSQL để bật bộ lọc chủ đề

Triển khai DB writer từ phiên bản này để nó áp dụng [schema mới](../dbwriter/schema.sql) khi khởi động. PostgreSQL tính cột `topic_labels` từ metadata, nội dung và hashtag đã lưu, kể cả các bản ghi cũ. Lần thêm cột đầu tiên ghi lại bảng `kol.social_events` và giữ khóa độc quyền trong lúc thực hiện. Với PostgreSQL từ xa, hoàn tất bước này trên máy chủ trước khi dùng Bóng đá hoặc Giải trí trong dashboard local.

### Ảnh đại diện KOL

Danh sách và chi tiết KOL trả thêm `avatar_url` hoặc `null`. Backend tra hồ sơ công khai theo `kol_id` theo lô và lưu URL trong cache một giờ. Để bật ảnh kênh YouTube, điền `YOUTUBE_API_KEY` vào `backend/.env.remote` trước khi chạy Uvicorn. Bluesky dùng API hồ sơ công khai. Streamlit hiển thị chữ cái đầu khi URL chưa có hoặc ảnh không tải được.

## Dùng PostgreSQL từ xa (Git Bash trên Windows)

Chạy từ thư mục gốc của repo. Dùng tài khoản chỉ đọc do quản trị viên PostgreSQL cấp. FastAPI truy vấn PostgreSQL trực tiếp, nên máy chạy backend chỉ cần kết nối được tới cổng PostgreSQL của máy chủ.

```bash
[ -f backend/.env.remote ] || cp backend/.env.remote.example backend/.env.remote
notepad.exe backend/.env.remote
```

Thay `REPLACE_ME` bằng mật khẩu trong `DATABASE_URL`. Mã hóa ký tự dành riêng trong phần mật khẩu theo URL, ví dụ `@` thành `%40` và `#` thành `%23`. Điều chỉnh user, port hoặc tên database nếu máy chủ dùng cấu hình khác. Git bỏ qua `backend/.env.remote`.

Profile mặc định yêu cầu PostgreSQL hỗ trợ TLS (`sslmode=require`). Nếu có chứng chỉ CA từ quản trị viên, dùng `sslmode=verify-full`, cấu hình `sslrootcert` và dùng hostname hoặc địa chỉ IP khớp với chứng chỉ máy chủ.

```bash
[ -f .venv-backend/Scripts/python.exe ] || py -3.11 -m venv .venv-backend
./.venv-backend/Scripts/python.exe -m pip install -r backend/requirements.txt
env -u DATABASE_URL ./.venv-backend/Scripts/python.exe -m uvicorn backend.app.main:app \
  --env-file backend/.env.remote --host 127.0.0.1 --port 8000
```

`env -u DATABASE_URL` giúp lệnh chạy ưu tiên profile kể cả khi Git Bash đang giữ `DATABASE_URL` từ lần chạy local. Mở `http://127.0.0.1:8000/api/v1/health` để kiểm tra kết nối, rồi mở `http://127.0.0.1:8000/docs` để thử các endpoint dashboard. Nếu health trả `503`, kiểm tra tài khoản, TLS và quyền truy cập cổng PostgreSQL từ máy chạy backend.
