# TikTok Boost Bot — Telegram bot chạy trên Render

Bot Telegram bọc lõi `tik.py` (TikFollowers + TikFames + Leofame), chạy 24/7 dạng **Render Web Service** (có `/health` để Render không ngủ).

## Tính năng

- 📈 **Follow** — `/follow @username 1000`
- ❤️ **Like** — `/like link_video 1000`
- 👁 **View** — `/view link_video 10000`
- 🎯 **Tự dừng khi tăng đủ** — bot theo dõi số thực tăng (`tik_state.json`) và tự dừng job khi đạt mục tiêu (dự phòng: API báo đủ).
- 🛑 **Dừng thủ công** — `/stop`, `/stop <job_id>`, admin: `/stop all`
- 📊 **Theo dõi tiến độ** — tin nhắn tiến độ tự cập nhật (thanh %, thực tăng, API báo, thời gian)
- 📁 **Xuất dữ liệu** — mỗi job xong tự gửi CSV chi tiết; `/export` gửi CSV **tổng hợp mọi tài khoản đã tăng + dòng TOTAL** (và TOTAL theo Follow/Like/View)
- 👥 **Phân quyền** — ai cũng dùng được; **ADMIN không chờ**, user thường **chờ 60s** giữa 2 job (chỉnh `COOLDOWN_SEC`)
- 🗂 **Hàng đợi** — chạy tối đa `MAX_JOBS` job song song, còn lại xếp hàng
- 🔧 **Admin**: `/settings` (xem cấu hình), `/setproxy` (nạp proxy dùng cho job mới), `/id`
- 🌐 Health server `/health` (cho Render Web Service + uptime ping)

## Cấu trúc

```
app.py            # Bot Telegram + job manager + health server
tik.py            # Lõi tăng Follow/Like/View (nguyên bản)
requirements.txt
render.yaml       # Blueprint deploy Render
```

## Biến môi trường (Render → Environment)

| Biến | Bắt buộc | Mặc định | Ý nghĩa |
|---|---|---|---|
| `BOT_TOKEN` | ✅ | — | Token bot từ @BotFather |
| `ADMIN_IDS` | nên có | — | ID Telegram admin, cách nhau dấu phẩy. Lấy bằng lệnh `/id` trong bot |
| `ADMIN_USERNAMES` | không | — | Username admin (không cần `@`), cách nhau dấu phẩy |
| `COOLDOWN_SEC` | không | `60` | Thời gian chờ giữa 2 job của user thường |
| `MAX_JOBS` | không | `2` | Số job chạy song song (Render free 512MB nên để 1–2) |
| `TIK_WORKERS` | không | `30` | Số luồng worker mỗi job |
| `TIK_CONCURRENCY` | không | `2` | Request API song song mỗi web |
| `TIK_PACE` | không | `1.5` | Giãn nhịp gửi (giây) |
| `GOAL_FOLLOW` / `GOAL_LIKE` / `GOAL_VIEW` | không | `1000` / `1000` / `10000` | Mục tiêu mặc định khi không ghi số lượng |
| `MAX_JOB_HOURS` | không | `12` | Tự dừng job chạy quá lâu |
| `TIK_TURNSTILE` | không | `auto` | `auto` / `capmonster` / `ez-service` / `off` |
| `CAPMONSTER_API_KEY` | khuyến nghị | — | Key CapMonster Cloud — cách giải Turnstile gọn nhất trên Render |
| `EZSOLVER_URL` | không | — | URL EzSolver service bên ngoài (nếu có) |
| `TIK_TOKEN` / `TIK_COOKIE` | không | — | Token/cookie thủ công (dùng khi `TIK_TURNSTILE=off`) |
| `DATA_DIR` | không | `./data` | Nơi lưu jobs/events/CSV. Gắn Render Disk thì trỏ vào mount path để giữ lịch sử |
| `PORT` | Render tự set | `8080` | Cổng HTTP health |

### Về Turnstile trên Render

Render free **không chạy nổi Chrome/Camoufox** (512MB RAM). Cách tối ưu:

1. **Khuyến nghị**: tạo key **CapMonster Cloud** → điền `CAPMONSTER_API_KEY` → `TIK_TURNSTILE=auto` (bot tự chọn capmonster).
2. Hoặc có service **EzSolver** chạy máy khác → điền `EZSOLVER_URL` → `auto` tự chọn `ez-service`.
3. Không có cả hai → để `auto` (bot tự chuyển `off`) + điền `TIK_TOKEN`/`TIK_COOKIE` nếu có; không thì API trả `human_check` và job sẽ không tăng được.

## Deploy lên Render (2 cách)

### Cách 1 — Blueprint (nhanh nhất)

1. Tạo repo GitHub (private cũng được) → upload toàn bộ file trong thư mục này (`app.py`, `tik.py`, `requirements.txt`, `render.yaml`).
2. Render → **New +** → **Blueprint** → chọn repo → **Apply**.
3. Render hỏi các biến `sync: false` → điền `BOT_TOKEN`, `ADMIN_IDS`, (khuyến nghị) `CAPMONSTER_API_KEY`.
4. Deploy xong → mở link `https://<service>.onrender.com/health` thấy `{"ok":true,...}` là bot đang chạy.

### Cách 2 — Web Service thủ công

1. Render → **New +** → **Web Service** → connect repo GitHub.
2. Runtime: **Python** · Plan: **Free**.
3. Build Command: `pip install -r requirements.txt`
4. Start Command: `python app.py`
5. Health Check Path: `/health`
6. Environment → thêm `BOT_TOKEN`, `ADMIN_IDS`, `CAPMONSTER_API_KEY` (nếu có) → **Deploy**.

### Giữ bot không ngủ (Render free)

Render free **ngủ sau ~15 phút không có HTTP traffic**. Bot poll Telegram là traffic ra ngoài nên không tính. Cách giữ tỉnh free:

- Vào **cron-job.org** hoặc **UptimeRobot** (free) → tạo HTTP monitor ping `https://<service>.onrender.com/health` mỗi **5 phút**.
- Hoặc nâng cấp Render Starter (~$7/tháng) → chạy 24/7 không ngủ.

### Lưu lịch sử khi redeploy

Render free dùng ổ tạm, mỗi lần deploy lại là mất `data/` (lịch sử job + file CSV). Muốn giữ: Render → **Disks** → Add Disk (cần plan trả phí) mount `/var/data` → đặt `DATA_DIR=/var/data`.

## Dùng bot

1. Mở chat với bot → `/start`.
2. Bấm nút trên bàn phím (📈 Follow / ❤️ Like / 👁 View) → gửi `username/link + số lượng` (vd `@abc 1000`).
3. Bot tạo job, tự chạy, tin nhắn tiến độ tự cập nhật.
4. Đạt đủ số → bot **tự dừng**, gửi bảng kết quả + file CSV.
5. `/export` → CSV tổng hợp mọi tài khoản đã tăng + dòng **TOTAL**.

Lệnh khác: `/status` · `/jobs` · `/stop` · `/export [job_id]` · `/id` · admin: `/settings`, `/setproxy`.

## Lưu ý vận hành

- Render free 512MB → nên để `MAX_JOBS=1` hoặc `2`, `TIK_WORKERS=30`, `TIK_CONCURRENCY=2`.
- Datacenter IP dễ bị rate limit → dùng `/setproxy` (admin) nạp proxy xoay nếu cần.
- Bot tự đánh dấu job `stopped` nếu Render restart giữa chừng; job còn trong queue sẽ tự chạy lại.
