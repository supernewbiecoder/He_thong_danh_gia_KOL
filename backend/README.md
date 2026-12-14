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

Gọi `GET /api/v1/dashboard/kols?period=1440&sort=followers` để lấy Top 10 KOL có lần hoạt động cuối trong 1 ngày, xếp theo số người theo dõi giảm dần. Bảng xếp hạng đọc trực tiếp `kol.kol_scores`.

| Tham số | Giá trị |
|---|---|
| `period` | `0` (mặc định, mọi thời gian), `30` (30 phút), `1440` (1 ngày), `4320` (3 ngày), `10080` (7 ngày) |
| `platform`, `search` | Lọc theo nền tảng và tìm theo tên tài khoản hoặc ID |
| `topic` | `all` (mặc định), `football` (Bóng đá) hoặc `entertainment` (Giải trí) |
| `sort` | `engagement_score` (điểm tổng, mặc định), `total_events` (tổng số sự kiện), `followers` (người theo dõi) |
| `limit`, `offset` | Mặc định `10` và `0` |

Khoảng thời gian chỉ lọc theo `last_event_at`. Điểm tổng và số sự kiện là số lũy kế. `total` là số KOL khớp bộ lọc trước khi phân trang. API trả `period_events: null` để phân biệt với số sự kiện bằng 0. Chủ đề Top KOL đọc từ `kol_scores.topic_labels`, còn bộ lọc chủ đề của phần Từ khóa dùng chủ đề bài đăng trong bảng tổng hợp theo giờ.

Với `sort=score_growth`, API lấy điểm lũy kế hiện tại trừ điểm ở bản ghi lịch sử mới nhất tại hoặc trước đầu kỳ. Chọn `period` khác `0`. API giữ nguyên khoảng đã chọn trong `growth_period_minutes` và dùng 0 điểm cho KOL chưa có bản ghi đầu kỳ.

Compose giữ lịch sử điểm 8 ngày theo mặc định (`HISTORY_RETENTION_DAYS`) để cửa sổ 7 ngày còn bản ghi trước đầu kỳ.

`GET /api/v1/dashboard/kols?include_summary=true` trả tổng sự kiện và điểm của tất cả KOL khớp bộ lọc, kể cả ngoài trang đang hiển thị. Với một khoảng thời gian, các tổng lấy chênh lệch giữa hiện tại và mốc đầu kỳ. KOL chưa có bản ghi đầu kỳ được tính từ 0 và được đếm trong `missing_baseline_kols`.

Nút **Xem thêm** gọi riêng `GET /api/v1/dashboard/kols/top?page=2&page_size=15`. Endpoint này dùng cùng các bộ lọc và kiểu sắp xếp, giới hạn ở 100 KOL đầu tiên, và nhận `page_size` là `10`, `15` hoặc `50`. `page` bắt đầu từ `1`. Phản hồi gồm `items` (có `avatar_url`), `page`, `page_size`, `total` trong Top 100 và `total_pages`.

Top 100 trả ngay URL avatar đã có trong cache. Khi `avatars_pending=true`, Streamlit đọc kết quả tra ảnh qua `GET /api/v1/dashboard/kols/avatars?kol_id=…&kol_id=…`, tối đa 50 ID. Endpoint này chỉ đọc cache. Danh sách xếp hạng và chữ cái đại diện xuất hiện trong lúc ảnh còn thiếu đang được tra ở nền.

### Tạo nhãn chủ đề cho KOL

Áp dụng `dbwriter/migrations/004_add_kol_topic_labels.sql` trên PostgreSQL primary đã có dữ liệu. Từ thư mục gốc repo, dùng `DATABASE_URL` của `kol_app` trỏ đến primary và chạy `python -m scripts.refresh_kol_topics`.

Tác vụ xét các bài gốc do KOL đăng trong 90 ngày, gộp bản ghi trùng theo nền tảng và ID nội dung. Mỗi chủ đề cần ít nhất 3 bài và chiếm ít nhất 30% số bài đã thu thập của KOL. KOL có thể mang cả hai nhãn. Nếu có dưới 3 bài để đánh giá, tác vụ giữ nhãn trước đó. Mục **Tất cả** bao gồm cả KOL chưa được gán nhãn.

Trên EC2, các unit `scripts/systemd/kol-topic-refresh.*` làm mới nhãn lúc 02:15 giờ Việt Nam mỗi ngày. Cài thư mục mã của tác vụ do `root` sở hữu tại `/opt/kol-topic-refresh`. Service dùng kết nối PostgreSQL và image của `kol-db-writer`.

### Từ khóa và KOL liên quan

`GET /api/v1/dashboard/keywords?period=4320&platform=youtube&kind=hashtag` trả hashtag nổi bật trên YouTube trong 3 ngày. `period` nhận `1440` (mặc định), `4320` hoặc `10080`. `kind` nhận `all`, `hashtag` hoặc `keyword`, và `topic` nhận `all`, `football` hoặc `entertainment`.

API đọc `kol.keyword_hourly_counts` đến giờ đã tổng hợp gần nhất và trả mốc đó trong `window_end`. Nếu chưa có đủ giờ liên tiếp cho khoảng yêu cầu, API trả `window_end: null` và danh sách rỗng. Mỗi bài đăng, bình luận hoặc trả lời đóng góp tối đa một lượt cho mỗi từ hay hashtag. Với `topic=all`, `total_count` lấy tổng lũy kế nếu đã có trong dữ liệu do stream processor lưu. Với một chủ đề cụ thể, API trả `null` cho `total_count`.

Với `sort=growth`, API xếp theo `count_growth = count - previous_count`. Hai kỳ liền nhau dùng cùng khoảng 1 giờ, 1 ngày, 3 ngày hoặc 7 ngày và cùng bộ lọc. Mốc 1 giờ dùng giờ đã tổng hợp gần nhất. Các giờ chưa có dữ liệu đóng góp 0 lượt. Khi mở KOL liên quan từ chế độ này, truyền `effective_period_minutes`, `window_end` và `allow_partial=true` để dùng đúng khoảng đã hiển thị.

Bấm vào một từ khóa hoặc hashtag để xem Top 10 KOL liên quan theo cùng khoảng thời gian, nền tảng và chủ đề. Ví dụ gọi `GET /api/v1/dashboard/keywords/kols?keyword=highlight&period=1440&topic=football`. API tìm đúng từ hoặc hashtag đã tổng hợp, xếp theo `matching_events` giảm dần rồi theo điểm tổng. Truyền `window_end` từ danh sách từ khóa để giữ cùng mốc thời gian khi mở chi tiết.

API trả danh sách trước và tra avatar còn thiếu ở nền. Tài khoản `kol_readonly` của FastAPI chỉ dùng để đọc dữ liệu.

### Cập nhật PostgreSQL để bật bộ lọc chủ đề

Triển khai DB writer từ phiên bản này để nó áp dụng [schema mới](../dbwriter/schema.sql) khi khởi động. PostgreSQL tính cột `topic_labels` từ metadata, nội dung và hashtag đã lưu, kể cả các bản ghi cũ. Lần thêm cột đầu tiên ghi lại bảng `kol.social_events` và giữ khóa độc quyền trong lúc thực hiện. Với PostgreSQL từ xa, hoàn tất bước này trên máy chủ trước khi dùng Bóng đá hoặc Giải trí trong dashboard local.

Sau khi có cột `topic_labels`, chạy [script tạo index cho bộ lọc chủ đề](sql/topic_filter_indexes.sql) trên PostgreSQL primary bằng tài khoản chủ bảng hoặc quản trị viên. Hai index hỗ trợ giới hạn theo thời gian trên mọi nền tảng và tìm bài gốc theo nhãn chủ đề. Chạy file bằng `psql -X -v ON_ERROR_STOP=1 -d kol -f backend/sql/topic_filter_indexes.sql` từ thư mục gốc, dùng thông tin kết nối tới primary. `CREATE INDEX CONCURRENTLY` cần chạy ngoài transaction và cho phép tiếp tục ghi vào bảng. Nếu dashboard đọc replica, index sẽ được đồng bộ qua WAL.

### Nạp số đếm từ khóa theo giờ

Trên PostgreSQL primary đã có dữ liệu, áp dụng migration `002_create_keyword_hourly_counts.sql` và `003_create_keyword_hourly_refreshes.sql` trong `dbwriter/migrations` nếu chưa áp dụng. Sau đó, từ thư mục gốc repo, dùng `DATABASE_URL` của tài khoản `kol_app` trỏ tới primary:

```bash
python -m scripts.refresh_keyword_hourly_counts --hours 168 --missing-only
```

Tác vụ nạp 168 giờ UTC đã kết thúc, xử lý từng giờ trong một giao dịch và có thể tiếp tục sau gián đoạn. Bảng `kol.keyword_hourly_refreshes` đánh dấu giờ đã xử lý, kể cả giờ không có từ khóa.

Để chạy định kỳ, kiểm tra đủ 168 giờ và tính lại 3 giờ gần nhất để nhận sự kiện đến muộn:

```bash
python -m scripts.refresh_keyword_hourly_counts --hours 168 --missing-only --refresh-recent-hours 3
```

Tăng `--refresh-recent-hours` nếu sự kiện hoặc cập nhật thường đến trễ hơn. Để tính lại số liệu cũ hơn theo yêu cầu, chạy với `--hours` tương ứng và bỏ `--missing-only`.

Trên EC2 chạy Docker, các unit trong `scripts/systemd` chạy tác vụ ở phút 05 mỗi giờ UTC. Cài cây mã của tác vụ vào `/opt/kol-keyword-refresh` dưới quyền sở hữu `root`. Service dùng image, mạng Docker và kết nối PostgreSQL của `kol-db-writer`. Xem lần chạy gần nhất bằng `journalctl -u kol-keyword-hourly-refresh.service -n 30`.

FastAPI luôn dùng số đếm theo giờ cho phần Từ khóa. Tác vụ nền vẫn đọc bảng sự kiện để cập nhật bảng tổng hợp. Các cập nhật trễ hơn khoảng làm mới của tác vụ cần được nạp lại để số liệu của những giờ đó khớp với bảng sự kiện.

Để tăng tốc tra KOL theo từ khóa, chạy [script tạo index](sql/keyword_hourly_term_window_index.sql) trên primary bằng `psql -X -v ON_ERROR_STOP=1 -d kol -f backend/sql/keyword_hourly_term_window_index.sql`. Chạy ở chế độ autocommit và xác nhận index đã đồng bộ nếu FastAPI đọc từ standby.

### Giữ chi tiết từ khóa trong 7 ngày

Xem trước số dòng nằm ngoài 168 giờ tính đến mốc kết thúc của giờ đã tổng hợp gần nhất:

```bash
python -m scripts.prune_keyword_hourly_counts
```

Tác vụ chỉ xóa các dòng cũ hơn mốc đó trong `kol.keyword_hourly_counts` khi dùng `--apply`. Mỗi giờ được xóa trong một giao dịch riêng, dùng cùng khóa với tác vụ tổng hợp giờ đó. Các mốc đã tổng hợp vẫn được lưu để job định kỳ giữ nguyên hành vi bỏ qua giờ đã xử lý.

Các unit `kol-keyword-hourly-retention.service` và `kol-keyword-hourly-retention.timer` chạy mỗi ngày lúc 03:30 giờ Việt Nam khi được cài và bật trên EC2. API tăng lượt dùng hiện cần 14 ngày trong bảng chi tiết để so đủ hai kỳ 7 ngày. Bật timer sau khi đã chuyển phần đó sang nguồn tổng hợp giữ đủ 14 ngày, hoặc khi chấp nhận rằng kỳ trước chỉ còn số liệu trong phạm vi được giữ.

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
