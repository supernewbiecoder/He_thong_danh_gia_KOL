# Module 3 – Xử lý Luồng Thời gian thực (Stream Processor)

Tài liệu này mô tả thiết kế, cơ chế hoạt động, định dạng dữ liệu đầu ra và cách vận hành của **Module 3 (`processor/`)**, giúp các thành viên phụ trách **Module 1 (Hạ tầng)**, **Module 2 (Collectors)**, **Module 4 (CSDL PostgreSQL)** và **Module 5 (API & Dashboard)** nắm rõ luồng dữ liệu để phối hợp và tích hợp.

---

## 1. Module 3 làm gì trong hệ thống?

Sau khi **Module 2 (`collectors/`)** thu thập bài đăng, bình luận, lượt thích/chia sẻ/theo dõi từ **Bluesky Firehose** và **YouTube Data API v3** đẩy vào Kafka (`kol.raw.bluesky`, `kol.raw.youtube`), **Module 3 (`stream-processor`)** đóng vai trò bộ xử lý trung tâm:

1. **Đọc luồng sự kiện thô** từ `kol.raw.bluesky` (6 partitions) và `kol.raw.youtube` (3 partitions) với consumer group `stream-processor`.
2. **Kiểm tra hợp lệ & Chống trùng lặp (Deduplication)** ngay trong RAM theo `event_id`. Bản ghi hỏng đẩy sang `kol.dlq`.
3. **Tính toán trạng thái trong RAM (In-Memory Stateful Aggregation)** theo cả **Tổng lũy kế** và **Cửa sổ trượt 15 phút (Sliding Window)**:
   - Tính điểm tương tác (`engagement_score`, `window_score`) và tốc độ tăng trưởng mỗi phút (`velocity_per_min`) cho từng KOL.
   - Tách `#hashtag`, `tags`, `facets` và từ khóa có nghĩa từ nội dung bài viết để đếm tần suất từ khóa thịnh hành (trending keywords).
4. **Định kỳ mỗi 5 giây (`FLUSH_INTERVAL_SEC`)** đẩy các bản ghi có thay đổi ra 2 topic đầu ra cho **Module 4 (DB)** và **Module 5 (API/Dashboard)**:
   - `kol.metrics.kol-scores` (`key = kol_id`, bật log compaction — luôn giữ bản điểm mới nhất của mỗi KOL).
   - `kol.metrics.keywords` (`key = keyword`).

```mermaid
flowchart LR
    subgraph M2["Module 2 - Collectors"]
        RAW1["kol.raw.bluesky (6 partitions)"]
        RAW2["kol.raw.youtube (3 partitions)"]
    end

    subgraph M3["Module 3 - Stream Processor (group: stream-processor)"]
        direction TB
        DEDUP["1. Validate Schema & Lọc trùng\n(LRU Cache 200.000 event_id)"]
        TOKEN["2. Tách Hashtag / Tags / Keyword\n(Lọc stopwords theo ngôn ngữ)"]
        WINDOW["3. In-Memory State\n(Lũy kế + Cửa sổ trượt 15 phút)"]
        FLUSH["4. Flush mỗi 5s & Commit Offset\n(At-Least-Once)"]
        DEDUP --> TOKEN --> WINDOW --> FLUSH
    end

    subgraph Out["Topics Đầu ra (Module 4 & 5 đọc)"]
        SCORES["kol.metrics.kol-scores\n(compacted, key = kol_id)"]
        KW["kol.metrics.keywords\n(key = keyword)"]
        DLQ["kol.dlq\n(Bản ghi lỗi)"]
    end

    RAW1 & RAW2 -->|key = kol_id| DEDUP
    FLUSH --> SCORES & KW
    DEDUP -. "Sai JSON / Thiếu trường" .-> DLQ
```

---

## 2. Cách chạy Module 3

### Chạy bằng Docker Compose (cùng cụm Kafka)
```bash
# Chạy riêng Module 3 trên nền cụm Kafka đã bật
docker compose --profile processor up -d --build

# Hoặc bật đồng thời cả Module 2 (cào dữ liệu thật) + Module 3 (tính điểm)
docker compose --profile collectors --profile processor up -d --build

# Xem log xử lý trực tiếp
docker compose logs -f stream-processor

# Nhân bản (scale) thành 3 instance song song để chia nhau 9 partitions
docker compose --profile processor up -d --scale stream-processor=3
```

### Xem nhanh Bảng xếp hạng KOL & Top từ khóa từ Kafka trên Terminal
```bash
python processor/view_leaderboard.py
# Hoặc nếu kết nối vào máy chủ dùng chung qua Tailscale:
python processor/view_leaderboard.py --bootstrap HOST:9092,HOST:9093,HOST:9094
```

### Chạy mô phỏng độc lập (Không cần bật Docker/Kafka) & Chạy Unit Test
```bash
python -m unittest discover -s processor/tests -v
python processor/demo_local.py
```

### Kiểm thử đầu-cuối trên máy, kể cả rebalance (cần Docker, không cần cụm thật)
```bash
./scripts/test-module-3-local.sh          # khoảng 2 phút, tự dọn sạch khi xong
KEEP=1 ./scripts/test-module-3-local.sh   # giữ môi trường lại để xem
```

---

## 3. Hợp đồng dữ liệu đầu ra (Dành cho Module 4 & Module 5)

Module 3 xuất dữ liệu JSON UTF-8 ra 2 topic. Định nghĩa JSON Schema đầy đủ nằm tại [`config/schemas/kol-score.schema.json`](../config/schemas/kol-score.schema.json) và [`config/schemas/keyword-metric.schema.json`](../config/schemas/keyword-metric.schema.json).

### 3.1. Topic `kol.metrics.kol-scores` (Message key = `kol_id`)

Mỗi khi một KOL có sự kiện mới (hoặc sự kiện cũ trôi khỏi cửa sổ 15 phút), Module 3 đẩy bản cập nhật của KOL đó vào topic này:

```json
{
  "kol_id": "youtube:UC_khoai_lang_thang",
  "platform": "youtube",
  "handle": "@KhoaiLangThang",
  "followers": 2450000,
  "total_events": 49,
  "window_events": 18,
  "window_minutes": 15,
  "event_breakdown": {
    "post": 12,
    "comment": 21,
    "reply": 16,
    "like": 0,
    "repost": 0,
    "follow": 0,
    "delete": 0
  },
  "metrics_total": {
    "likes": 27210,
    "shares": 3316,
    "comments": 6594,
    "views": 384343
  },
  "metrics_window": {
    "likes": 9400,
    "shares": 1120,
    "comments": 2150,
    "views": 125000
  },
  "engagement_score": 67549.43,
  "window_score": 22742.0,
  "velocity_per_min": 1516.13,
  "top_hashtags": ["skincare", "tech", "routine", "gaming", "livestream"],
  "last_event_at": "2026-11-12T16:27:06.555+00:00",
  "updated_at": "2026-11-12T16:27:06.555+00:00"
}
```

**Ý nghĩa các trường quan trọng cho Dashboard (Module 5):**
- `engagement_score`: Tổng điểm tương tác tích lũy của KOL (dùng để xếp hạng **Top KOL toàn thời gian**).
- `window_score`: Điểm tương tác chỉ tính trong 15 phút gần nhất (dùng để xếp hạng **KOL đang thịnh hành / Trending KOLs**).
- `velocity_per_min`: Tốc độ tăng điểm trung bình mỗi phút trong cửa sổ hiện tại (`window_score / window_minutes`).
- `top_hashtags`: tối đa 5 hashtag xuất hiện nhiều nhất cùng KOL đó.

### 3.2. Topic `kol.metrics.keywords` (Message key = `keyword`)

> **Mỗi message là số đếm MỘT PHẦN, của một partition đầu vào (`source_partition`).** Event được chia partition theo `kol_id`, nên mỗi pod chỉ thấy KOL của các partition nó giữ. Số thật của một từ khóa = tổng message mới nhất của từng `source_partition`. `metrics-writer` đã cộng sẵn vào bảng `kol.keyword_metrics`, nên **Module 5 chỉ cần đọc bảng đó**. Ai đọc thẳng topic thì phải tự cộng (xem `processor/view_leaderboard.py`).

Mỗi chu kỳ flush (5 giây):
- Từ khóa **đã từng được publish** được publish lại mỗi khi số đếm thay đổi, kể cả khi giảm về 0, để PostgreSQL không giữ số cũ.
- Tối đa `TOP_KEYWORDS_LIMIT` (mặc định 100) từ khóa **mới** được publish lần đầu, ưu tiên từ khóa có nhiều KOL nhắc tới nhất.

```json
{
  "keyword": "skincare",
  "source_partition": "kol.raw.bluesky:3",
  "is_hashtag": true,
  "count": 76,
  "total_count": 210,
  "window_minutes": 15,
  "velocity_per_min": 5.07,
  "platforms": {
    "bluesky": 34,
    "youtube": 42
  },
  "unique_kols": 6,
  "updated_at": "2026-11-12T16:27:06.555+00:00"
}
```

**Ý nghĩa các trường:**
- `is_hashtag`: `true` nếu là thẻ `#hashtag` / `tags` / `facets`, `false` nếu là từ khóa tách từ nội dung văn bản (`text`).
- `count`: Số lần xuất hiện trong 15 phút gần nhất (giảm dần về 0 nếu không còn ai nhắc tới).
- `total_count`: Tổng số lần xuất hiện lũy kế.
- `platforms`: Số lần xuất hiện trong 15 phút qua trên từng nền tảng (`bluesky`, `youtube`).
- `unique_kols`: Số lượng KOL khác nhau có bài viết/tương tác chứa từ khóa này trong 15 phút qua. Cộng các partition lại vẫn đúng vì mỗi KOL chỉ nằm ở một partition.
- Ngưỡng "ít nhất `MIN_KEYWORD_KOLS` KOL" (mặc định 2) do `metrics-writer` áp dụng trên **tổng** các partition.

---

## 4. Thuật toán & Quyết định kỹ thuật trong Module 3

### 4.1. Công thức tính điểm tương tác KOL (`ScoringWeights`)
Mỗi sự kiện hợp lệ của một KOL được tính điểm theo công thức:

$$\text{EventScore} = w_{\text{event}} + 1.0 \times \text{likes} + 3.0 \times \text{comments} + 5.0 \times \text{shares} + 0.01 \times \text{views}$$

Trong đó điểm gốc theo loại sự kiện ($w_{\text{event}}$):
- `post` = **5.0** · `follow` = **4.0** · `repost` = **3.0** · `comment` = **2.0** · `reply` = **2.0** · `like` = **1.0** · `delete` = **0.0**.
- Các trọng số này có thể điều chỉnh qua biến môi trường (`WEIGHT_LIKE_METRIC`, `WEIGHT_COMMENT_METRIC`, `WEIGHT_SHARE_METRIC`, `WEIGHT_VIEW_METRIC`...) mà không cần sửa code.

### 4.2. Vì sao tính toán trong RAM không bị lệch khi chạy nhiều Consumer?
- Module 2 (`collectors/`) publish mọi sự kiện với **Kafka message key = `kol_id`**.
- Kafka đảm bảo mọi message có cùng `kol_id` luôn đi vào **đúng một partition duy nhất** theo thứ tự thời gian.
- Nhờ vậy, mỗi instance `stream-processor` giữ toàn bộ trạng thái (`KOLRecord`) của các KOL thuộc partition được giao ngay trong RAM mà không cần khóa phân tán (distributed lock) giữa các container.

### 4.3. Cửa sổ trượt (Sliding Window) hoạt động thế nào?
- Mỗi `KOLRecord` và `KeywordRecord` lưu một hàng đợi hai đầu (`collections.deque`) chứa dấu thời gian (`timestamp`) và đóng góp của từng sự kiện trong `WINDOW_MINUTES` (15 phút).
- Khi có sự kiện mới hoặc đến chu kỳ flush (5 giây), hàm `evict_expired()` tự động cắt bỏ các mẫu cũ hơn `now - 15 phút` ở đầu `deque` và trừ tương ứng khỏi `window_score`, `metrics_window` và `count`.
- Chỉ những bản ghi có cờ `dirty = True` (vừa có sự kiện mới hoặc vừa hết hạn sự kiện cũ) mới được gửi ra Kafka để tiết kiệm băng thông.

### 4.4. Tách từ khóa & Lọc nhiễu (`processor/tokenizer.py`)
0. Chỉ tách từ khóa cho event có nội dung do người viết: `post`, `reply`, `comment`. Like/repost của Bluesky mang theo nội dung bài gốc, nếu đếm thì một bài 1.000 like sẽ bị đếm từ khóa 1.000 lần.
1. Lấy toàn bộ thẻ từ `hashtags`, `tags` (YouTube) và `facets` kiểu `tag` (Bluesky Jetstream) $\rightarrow$ đánh dấu `is_hashtag = True`.
2. Xóa URL rồi quét các thẻ `#tag` nằm trong nội dung `text` $\rightarrow$ đánh dấu `is_hashtag = True` (nhờ xóa URL trước, `https://x.com/page#anchor` không bị nhận nhầm thành hashtag).
3. Xóa URL (`http/https`), xóa `@mention`, tách các từ có độ dài $\ge 3$ ký tự và lọc qua bộ **stopwords theo ngôn ngữ của bài** (`processor/tokenizer.py`): tiếng Việt (có dấu và không dấu) và tiếng Anh luôn được lọc; bài có `lang` là `de`, `es`, `pt`, `fr`, `nl` lọc thêm stopword của ngôn ngữ đó; bài không có `lang` lọc theo tất cả. Tách riêng từng ngôn ngữ vì một từ có thể là stopword ở ngôn ngữ này nhưng có nghĩa ở ngôn ngữ khác ("die" trong tiếng Đức và tiếng Anh). Mảnh của link trần như `youtu.be`, `bsky.app` cũng bị bỏ $\rightarrow$ đánh dấu `is_hashtag = False`.

### 4.5. Độ bền dữ liệu: Exactly-Once, Deduplication & Rebalance-safe
- **Tắt auto-commit (`enable.auto.commit = False`)**: offset được commit **trong cùng Kafka transaction** với kết quả `kol.metrics.*` (xem 4.8).
- **Chống tính trùng (`DedupCache`)**: Lưu 200.000 `event_id` gần nhất theo cơ chế LRU. Nếu consumer khởi động lại hoặc rebalance và đọc lại vài message cũ, `DedupCache` phát hiện `event_id` đã xử lý và bỏ qua.
- **Xử lý khi Rebalance (`on_revoke`) & Tắt container (`SIGTERM`)**: Trước khi nhả partition cho consumer khác hoặc dừng container, `stream-processor` gọi `flush_and_commit(sync_commit=True)` để đẩy nốt dữ liệu trong RAM ra Kafka và commit offset đồng bộ. Sau đó nó **xóa khỏi RAM** KOL và từ khóa của các partition vừa nhả (`StreamState.drop_sources`), và publish số đếm 0 cho các từ khóa của partition đó. Nếu partition quay lại, KOL được khôi phục mới từ PostgreSQL chứ không dùng số cũ trong RAM.
- **Dead-Letter Queue (`kol.dlq`)**: Message sai JSON hoặc thiếu trường bắt buộc được bọc kèm nguyên nhân (`invalid_json`, `schema_validation`), partition và offset rồi gửi vào `kol.dlq`.

---

### 4.6. Cập nhật 13/11/2026

- **Profile KOL chỉ lấy từ event của chính KOL:** `handle` và `followers` chỉ cập nhật khi `author.id` trùng với KOL. Trước đây event đầu tiên của một KOL có thể là bình luận của fan, nên tên fan bị gán cho KOL.
- **Cửa sổ 15 phút theo thời điểm thu thập (`ingested_at`):** event cũ (đọc lại sau khi khởi động lại, hoặc tồn đọng) vẫn cộng vào điểm lũy kế nhưng không cộng vào `window_score`.
- **Giới hạn RAM (`MAX_ACTIVE_KOLS`, mặc định 50.000):** firehose Bluesky thấy hàng triệu tài khoản. Khi vượt giới hạn, KOL lâu không hoạt động nhất (đã được publish) bị xóa khỏi RAM.
- **Khôi phục trạng thái từ PostgreSQL (`DATABASE_URL`):** gặp KOL chưa có trong RAM (sau restart, rebalance hoặc bị xóa) thì đọc điểm lũy kế từ `kol.kol_scores`, mỗi batch một truy vấn. PostgreSQL tạm mất kết nối thì processor vẫn chạy, chỉ không khôi phục (thử lại sau 30 giây).
- **Từ khóa tiếng Việt theo cụm hai âm tiết:** văn bản tiếng Việt (`lang = vi`, hoặc có chữ chỉ tiếng Việt mới có như ơ, ư, đ, ạ, ả, ễ; các chữ dùng chung với tiếng Bồ Đào Nha, Pháp, Romania như ã, é, ă không tính, nên "não", "são" không bị coi là tiếng Việt) được tách thành cụm như "sản phẩm", "làn da" thay vì từng âm tiết; từ tiếng Anh từ 4 chữ cái trở lên (iphone, review) vẫn giữ nguyên.
- **Từ khóa cần ít nhất `MIN_KEYWORD_KOLS` KOL (mặc định 2)** trong cửa sổ mới được tính là thịnh hành, để loại từ của một tài khoản spam. (Từ 07/12 ngưỡng này do `metrics-writer` áp dụng, xem 4.7.)
- **Kết quả đã được lưu vào PostgreSQL** bởi `dbwriter/metrics_writer.py` (bảng `kol.kol_scores`, `kol.keyword_metrics`, `kol.kol_score_history`), và Grafana có dashboard "KOL Leaderboard" đọc từ đó.

### 4.7. Cập nhật 07/12/2026: sửa sai số khi chạy nhiều pod

- **Từ khóa đếm theo partition rồi cộng lại.** Trước đây mỗi pod publish số đếm của riêng mình với cùng `key = keyword`, và `metrics-writer` ghi đè, nên `count`/`unique_kols` chỉ là số của một pod. Nay mỗi message mang `source_partition`; `metrics-writer` lưu từng phần vào `kol.keyword_partials` rồi cộng vào `kol.keyword_metrics` (Module 5 và Grafana không phải sửa). Phần của một partition không được cập nhật quá một cửa sổ so với phần mới nhất (pod chết mà chưa kịp đưa về 0) bị bỏ qua khi cộng.
- **Ngưỡng `MIN_KEYWORD_KOLS` chuyển sang `metrics-writer`**, áp trên tổng các partition (không pod nào thấy đủ mọi KOL).
- **Rebalance không để lại trạng thái cũ:** xem 4.5.
- **Rebalance kiểu tăng dần (`partition.assignment.strategy = cooperative-sticky`).** Với kiểu mặc định (eager), mỗi lần thêm hoặc bớt pod thì mọi pod nhả **tất cả** partition, nên mọi cửa sổ 15 phút bị xóa. Nay chỉ partition thật sự đổi chủ bị thu hồi. Partition bị mất đột ngột (`on_lost`, ví dụ pod bị treo quá session timeout) chỉ bị xóa khỏi RAM, không commit và không publish.
  - ⚠️ **Lần deploy đầu tiên sau bản này:** Kafka không cho pod kiểu cũ (eager) và pod kiểu mới (cooperative) ở chung một consumer group. Hãy tắt hết pod cũ rồi mới bật pod mới: `kubectl -n kol-system scale deploy/stream-processor --replicas=0`, apply bản mới, rồi scale lại 2. Từ lần sau rolling update bình thường.
- **Kiểm thử đầu-cuối trên máy (`scripts/test-module-3-local.sh`).** Script dựng một môi trường riêng (Kafka 1 broker, PostgreSQL, metrics-writer, 2 processor; Compose project `kol-m3-e2e`, cổng 29092) rồi kiểm tra: tổng từ khóa đúng khi 2 pod chia 9 partition; khi scale lên 3 pod chỉ partition bị chuyển mới về 0, không đếm trùng; sau rebalance `total_events` của mọi KOL vẫn đúng (khôi phục từ PostgreSQL). Không đụng tới cụm thật; xong tự xóa (`KEEP=1` để giữ lại).
- **Từ khóa đã publish luôn được publish đến khi về 0.** Trước đây từ khóa nguội mà rơi khỏi top 100 thì không bao giờ được gửi số 0, nên PostgreSQL giữ số cũ mãi.
- **Like/repost/follow không còn đếm từ khóa** (xem 4.4), URL anchor không còn thành hashtag.
- **`last_event_at` chỉ tiến lên**, không lùi khi event đến lệch thứ tự.
- **Khôi phục từ PostgreSQL có `statement_timeout` 5 giây**, để PostgreSQL chậm không làm treo vòng đọc Kafka.

### 4.8. Cập nhật 07/12/2026: exactly-once, metrics dạng ảnh chụp, bộ nhớ và vận hành

- **Exactly-once bằng Kafka transactions.** Mỗi lần flush, toàn bộ kết quả (`kol.metrics.*`), bản ghi DLQ và offset đã đọc được commit trong **một transaction**. Pod chết giữa chừng thì transaction bị hủy: pod mới đọc lại đúng các event đó và lấy tổng của lần commit cuối từ PostgreSQL (`metrics-writer` đọc với `isolation.level=read_committed`, nên không bao giờ thấy kết quả của transaction bị hủy). Kết quả: không mất, không đếm trùng. Transaction hỏng hoặc bị mất partition đột ngột (`on_lost`) thì pod thoát mã 1 để Kubernetes khởi động lại sạch.
- **Chờ `metrics-writer` trước khi khôi phục.** Sau khi được giao partition, trước lần khôi phục KOL đầu tiên từ PostgreSQL, processor chờ (tối đa `RESTORE_WAIT_SEC`, mặc định 30 giây) cho đến khi `metrics-writer` (group `METRICS_WRITER_GROUP`) đã ghi hết `kol.metrics.kol-scores`. Nếu không chờ, pod mới có thể đọc tổng cũ của KOL, chưa có kết quả mà pod trước vừa commit.
- **Metrics là ảnh chụp lũy kế, chỉ cộng phần tăng.** Collector gửi `likes`/`views` của một video là **tổng tại thời điểm đọc**, cùng `event_id` mỗi lần đọc lại. Trước đây lần đọc lại bị bỏ qua (trùng `event_id`), còn sau khi khởi động lại thì cả ảnh chụp bị cộng thêm lần nữa. Nay mỗi KOL nhớ số đã tính của tối đa 50 nội dung (`content_snapshots`, lưu kèm điểm trong `kol.kol_scores`): lần đọc lại chỉ cộng phần tăng; số giảm (bỏ like) không bị trừ và không bị cộng lại khi tăng trở lại.
  - Để bắt được phần tăng **trong lúc** collector đang chạy, Module 2 cần gửi lại video khi số thay đổi (hiện collector chỉ gửi lại sau khi khởi động lại, vì nó bỏ qua `event_id` đã gửi).
- **Bộ nhớ.** Mẫu cửa sổ dùng `slots` (nhẹ hơn khoảng một nửa). `MAX_ACTIVE_KEYWORDS` (mặc định 200.000) giới hạn số từ khóa mỗi pod: từ khóa chưa từng publish bị bỏ trước, ít lượt nhất trước. Khi loại KOL khỏi RAM, KOL có cửa sổ trống được ưu tiên (tránh để lại `window_score` cũ trong PostgreSQL), và chỉ loại KOL đã publish hơn 60 giây (để `metrics-writer` kịp lưu).
- **Liveness probe.** Vòng lặp chính chạm file `HEARTBEAT_FILE` mỗi vòng; Kubernetes khởi động lại pod nếu file không đổi quá 2 phút.
- **Scale theo consumer lag (tùy chọn):** [`k8s/addons/keda/scaledobject-stream-processor.yaml`](../k8s/addons/keda/scaledobject-stream-processor.yaml).
- **Kiểm thử đầu-cuối** thêm hai kịch bản: kill -9 một pod ngay sau khi có event mới (tổng vẫn đúng), và gửi lại cùng một video với số like tăng dần, kể cả sau khi kill toàn bộ pod.

## 5. Giám sát (Prometheus Metrics)

Mỗi container `stream-processor` mở cổng `:8000/metrics` và được Prometheus tự động thu thập qua DNS discovery (`monitoring/prometheus/prometheus.yml`) hoặc Pod annotation trên Kubernetes (`k8s/base/processor/deployment.yaml`):

| Metric | Loại | Ý nghĩa |
|---|---|---|
| `processor_events_consumed_total{platform,event_type}` | Counter | Số sự kiện hợp lệ đã xử lý theo nền tảng & loại |
| `processor_events_deduplicated_total` | Counter | Số sự kiện trùng `event_id` đã lọc bỏ |
| `processor_dlq_messages_total{reason}` | Counter | Số message lỗi đẩy vào `kol.dlq` |
| `processor_kol_scores_published_total` | Counter | Số bản ghi điểm KOL đã xuất ra `kol.metrics.kol-scores` |
| `processor_keywords_published_total` | Counter | Số bản ghi từ khóa đã xuất ra `kol.metrics.keywords` |
| `processor_delivery_failures_total{topic}` | Counter | Số message Kafka không nhận sau khi đã retry hết (transaction đó bị hủy, pod khởi động lại) |
| `processor_transactions_total{result}` | Counter | Số transaction `committed` / `aborted` / `failed` |
| `processor_restore_wait_seconds` | Histogram | Thời gian chờ `metrics-writer` trước khi khôi phục KOL từ PostgreSQL |
| `processor_kols_evicted_total` / `processor_kols_restored_total` | Counter | Số KOL bị đưa khỏi RAM / được khôi phục từ PostgreSQL |
| `processor_event_processing_seconds` | Histogram | Thời gian xử lý in-memory cho mỗi sự kiện |
| `processor_e2e_latency_seconds` | Histogram | Độ trễ từ lúc tạo message trên Kafka đến lúc Module 3 xử lý |
| `processor_active_kols` / `processor_active_keywords` | Gauge | Số KOL và từ khóa đang được giữ trong RAM |
| `processor_assigned_partitions` / `processor_rebalances_total` | Gauge / Counter | Số partition đang nắm giữ và số lần rebalance |

---

## 6. Những điểm cần phối hợp tiếp với các thành viên trong nhóm

1. **Với thành viên Module 4 (`dbwriter/` – PostgreSQL):**
   - Hiện tại `dbwriter/main.py` mới đọc `kol.raw.bluesky` và `kol.raw.youtube` để lưu sự kiện gốc vào bảng `kol.social_events`.
   - Để lưu thêm kết quả đã tính toán của Module 3 vào PostgreSQL phục vụ truy vấn lịch sử/API, `dbwriter` có thể subscribe thêm `kol.metrics.kol-scores` và `kol.metrics.keywords` (hoặc tách 1 consumer group `postgres-metrics-writer`) và upsert vào 2 bảng gợi ý sau:
     ```sql
     CREATE TABLE IF NOT EXISTS kol.kol_scores (
         kol_id            text        PRIMARY KEY,
         platform          text        NOT NULL,
         handle            text,
         followers         integer,
         total_events      integer     NOT NULL DEFAULT 0,
         window_events     integer     NOT NULL DEFAULT 0,
         window_minutes    integer     NOT NULL DEFAULT 15,
         event_breakdown   jsonb       NOT NULL DEFAULT '{}'::jsonb,
         metrics_total     jsonb       NOT NULL DEFAULT '{}'::jsonb,
         metrics_window    jsonb       NOT NULL DEFAULT '{}'::jsonb,
         engagement_score  double precision NOT NULL DEFAULT 0,
         window_score      double precision NOT NULL DEFAULT 0,
         velocity_per_min  double precision NOT NULL DEFAULT 0,
         top_hashtags      text[]      NOT NULL DEFAULT '{}',
         last_event_at     timestamptz,
         updated_at        timestamptz NOT NULL DEFAULT now()
     );

     CREATE TABLE IF NOT EXISTS kol.keyword_metrics (
         keyword           text        PRIMARY KEY,
         is_hashtag        boolean     NOT NULL DEFAULT false,
         count             integer     NOT NULL DEFAULT 0,
         total_count       integer     NOT NULL DEFAULT 0,
         window_minutes    integer     NOT NULL DEFAULT 15,
         velocity_per_min  double precision NOT NULL DEFAULT 0,
         platforms         jsonb       NOT NULL DEFAULT '{}'::jsonb,
         unique_kols       integer     NOT NULL DEFAULT 0,
         updated_at        timestamptz NOT NULL DEFAULT now()
     );
     ```
2. **Với thành viên Module 5 (REST API & Dashboard):**
   - Dashboard có thể lấy **Top KOL** và **Trending Keywords** theo 2 cách:
     - Truy vấn trực tiếp từ bảng `kol.kol_scores` và `kol.keyword_metrics` trong PostgreSQL (bằng tài khoản `kol_readonly`).
     - Hoặc dùng Kafka consumer đọc trực tiếp từ `kol.metrics.kol-scores` và `kol.metrics.keywords` để đẩy qua WebSocket/SSE lên giao diện theo thời gian thực (mỗi 5 giây).
3. **Với thành viên giữ máy chủ dùng chung (`scripts/shared.sh`):**
   - Sau khi merge nhánh Module 3 vào `main`, có thể thêm `stream-processor` vào `docker-compose.shared.yml` và lệnh `dc up` trong `scripts/shared.sh` để máy chủ dùng chung tự động chạy luôn Module 3 cho cả nhóm.
