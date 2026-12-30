#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TikTok Boost Bot — Telegram bot chạy trên Render (Web Service).

- Bọc lõi tik.py (TikFollowers + TikFames + Leofame) bằng subprocess riêng cho từng job.
- Ai cũng dùng được; ADMIN dùng liên tục, user thường nghỉ 60s giữa 2 job.
- Tự dừng khi số lượng thực tăng đạt mục tiêu.
- Xuất CSV từng job + /export xuất tổng hợp tất cả tài khoản đã tăng (có dòng TOTAL).
- Có HTTP health server (/health) để chạy dạng Render Web Service free.
"""
from __future__ import annotations

import csv
import hashlib
import html
import io
import json
import os
import re
import signal
import subprocess
import sys
import threading
import time
import traceback
from collections import deque
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import requests

# ──────────────────────────── CONFIG ────────────────────────────
HERE = os.path.dirname(os.path.abspath(__file__))
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
ADMIN_IDS = {int(x) for x in re.split(r"[,\s]+", os.getenv("ADMIN_IDS", "")) if x.strip().isdigit()}
ADMIN_USERNAMES = {
    x.strip().lstrip("@").lower()
    for x in re.split(r"[,\s]+", os.getenv("ADMIN_USERNAMES", ""))
    if x.strip()
}
TIK_PY = os.path.join(HERE, "tik.py")
DATA_DIR = os.path.abspath(os.getenv("DATA_DIR", os.path.join(HERE, "data")))
JOBS_DIR = os.path.join(DATA_DIR, "jobs")
DATA_FILE_JOBS = os.path.join(DATA_DIR, "jobs.json")
DATA_FILE_USERS = os.path.join(DATA_DIR, "users.json")
DATA_FILE_EVENTS = os.path.join(DATA_DIR, "events.json")
DATA_FILE_SETTINGS = os.path.join(DATA_DIR, "settings.json")

PORT = int(os.getenv("PORT", "8080"))
COOLDOWN_SEC = int(os.getenv("COOLDOWN_SEC", "60"))
MAX_JOBS = max(1, int(os.getenv("MAX_JOBS", "2")))
MAX_ACTIVE_PER_USER = max(1, int(os.getenv("MAX_ACTIVE_PER_USER", "2")))
MAX_ACTIVE_ADMIN = max(1, int(os.getenv("MAX_ACTIVE_ADMIN", "10")))
TIK_WORKERS = int(os.getenv("TIK_WORKERS", "30"))
TIK_CONCURRENCY = int(os.getenv("TIK_CONCURRENCY", "2"))
TIK_PACE = os.getenv("TIK_PACE", "1.5")
MAX_JOB_HOURS = float(os.getenv("MAX_JOB_HOURS", "12"))
GOAL_FOLLOW = int(os.getenv("GOAL_FOLLOW", "1000"))
GOAL_LIKE = int(os.getenv("GOAL_LIKE", "1000"))
GOAL_VIEW = int(os.getenv("GOAL_VIEW", "10000"))
MAX_GOAL = int(os.getenv("MAX_GOAL", "2000000"))
PROGRESS_EVERY = int(os.getenv("PROGRESS_EVERY", "15"))
VN_TZ = timezone(timedelta(hours=7))

TG_API = f"https://api.telegram.org/bot{BOT_TOKEN}"
TG_FILE = f"https://api.telegram.org/file/bot{BOT_TOKEN}"

os.makedirs(JOBS_DIR, exist_ok=True)

for _p in (DATA_FILE_JOBS, DATA_FILE_USERS, DATA_FILE_EVENTS, DATA_FILE_SETTINGS):
    if not os.path.exists(_p):
        with open(_p, "w", encoding="utf-8") as _f:
            json.dump({} if not _p.endswith("settings.json") else {"proxies": ""}, _f)

_LOCK = threading.RLock()


def now_ts() -> float:
    return time.time()


def load_json(path, default):
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def save_json(path, data) -> None:
    tmp = f"{path}.{os.getpid()}.{threading.get_ident()}.tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=1)
        os.replace(tmp, path)
    except Exception:
        pass


def fmt_num(v) -> str:
    try:
        n = int(v)
    except Exception:
        return str(v)
    s = f"{abs(n):,}".replace(",", ".")
    return ("-" + s) if n < 0 else s


def vn_time(ts: float) -> str:
    return datetime.fromtimestamp(ts, VN_TZ).strftime("%H:%M:%S %d/%m")


def human_dur(sec: float) -> str:
    sec = max(0, int(sec))
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    if h:
        return f"{h}h{m:02d}p"
    if m:
        return f"{m}p{s:02d}s"
    return f"{s}s"


# ──────────────────────────── STATE ────────────────────────────
JOBS: dict[str, dict] = load_json(DATA_FILE_JOBS, {})
USERS: dict[str, dict] = load_json(DATA_FILE_USERS, {})
EVENTS: list = load_json(DATA_FILE_EVENTS, [])
SETTINGS: dict = load_json(DATA_FILE_SETTINGS, {"proxies": ""})
if not isinstance(EVENTS, list):
    EVENTS = []

STATE = {
    "next_id": max([int(k) for k in JOBS.keys() if str(k).isdigit()] or [0]) + 1,
    "queue": deque(),
    "running": {},      # job_id -> {"proc": Popen, "thread": Thread}
    "pending": {},      # user_id -> {"kind": str, "ts": float}
    "last_submit": {},  # user_id -> ts (cooldown non-admin)
}
START_TIME = now_ts()


def save_jobs() -> None:
    with _LOCK:
        save_json(DATA_FILE_JOBS, JOBS)


def save_users() -> None:
    with _LOCK:
        save_json(DATA_FILE_USERS, USERS)


def save_events() -> None:
    with _LOCK:
        save_json(DATA_FILE_EVENTS, EVENTS)


def save_settings() -> None:
    with _LOCK:
        save_json(DATA_FILE_SETTINGS, SETTINGS)


def is_admin(user: dict | None, user_id: int) -> bool:
    if user_id in ADMIN_IDS:
        return True
    if user and (user.get("username") or "").lower() in ADMIN_USERNAMES:
        return True
    return False


def touch_user(user: dict) -> None:
    uid = str(user.get("id"))
    with _LOCK:
        u = USERS.setdefault(uid, {"id": user.get("id"), "first": now_ts(), "jobs": 0})
        u["username"] = user.get("username") or u.get("username") or ""
        u["name"] = " ".join(x for x in [user.get("first_name"), user.get("last_name")] if x)
        u["last"] = now_ts()
        save_users()


# ──────────────────────────── TELEGRAM ────────────────────────────
def tg(method: str, timeout: float = 30, **params):
    """Gọi Telegram Bot API, tự retry khi bị 429."""
    if not BOT_TOKEN:
        return None
    for attempt in range(3):
        try:
            r = requests.post(f"{TG_API}/{method}", json=params, timeout=timeout)
            data = r.json()
            if data.get("ok"):
                return data.get("result")
            desc = str(data.get("description") or "")
            if data.get("error_code") == 429:
                wait = int(((data.get("parameters") or {}).get("retry_after") or 2))
                time.sleep(min(wait, 10))
                continue
            if data.get("error_code") == 400 and "message is not modified" in desc:
                return None
            print(f"[tg:{method}] {data.get('error_code')} {desc}", flush=True)
            return None
        except Exception as e:
            print(f"[tg:{method}] {type(e).__name__}: {e}", flush=True)
            time.sleep(1.5 + attempt)
    return None


def send_msg(chat_id, text: str, reply_markup=None, parse_mode="HTML"):
    params = {"chat_id": chat_id, "text": text[:4096], "disable_web_page_preview": True}
    if parse_mode:
        params["parse_mode"] = parse_mode
    if reply_markup:
        params["reply_markup"] = reply_markup
    return tg("sendMessage", **params)


def edit_msg(chat_id, message_id, text: str, reply_markup=None, parse_mode="HTML"):
    params = {"chat_id": chat_id, "message_id": message_id, "text": text[:4096], "disable_web_page_preview": True}
    if parse_mode:
        params["parse_mode"] = parse_mode
    if reply_markup:
        params["reply_markup"] = reply_markup
    return tg("editMessageText", **params)


def send_document(chat_id, filename: str, content: bytes, caption: str = ""):
    if not BOT_TOKEN:
        return None
    try:
        files = {"document": (filename, io.BytesIO(content), "text/csv")}
        data = {"chat_id": chat_id, "caption": caption[:1024], "parse_mode": "HTML"}
        r = requests.post(f"{TG_API}/sendDocument", data=data, files=files, timeout=60)
        out = r.json()
        if not out.get("ok"):
            print(f"[tg:sendDocument] {out.get('description')}", flush=True)
            return None
        return out.get("result")
    except Exception as e:
        print(f"[tg:sendDocument] {type(e).__name__}: {e}", flush=True)
        return None


def send_chat_action(chat_id, action="typing"):
    try:
        requests.post(f"{TG_API}/sendChatAction", json={"chat_id": chat_id, "action": action}, timeout=10)
    except Exception:
        pass


def main_keyboard():
    return {
        "keyboard": [
            [{"text": "📈 Follow"}, {"text": "❤️ Like"}, {"text": "👁 View"}],
            [{"text": "📊 Trạng thái"}, {"text": "🛑 Dừng"}],
            [{"text": "📁 Xuất dữ liệu"}, {"text": "❓ Hướng dẫn"}],
        ],
        "resize_keyboard": True,
        "is_persistent": True,
    }


BTN_FOLLOW = "📈 Follow"
BTN_LIKE = "❤️ Like"
BTN_VIEW = "👁 View"
BTN_STATUS = "📊 Trạng thái"
BTN_STOP = "🛑 Dừng"
BTN_EXPORT = "📁 Xuất dữ liệu"
BTN_HELP = "❓ Hướng dẫn"


# ──────────────────────────── HELPERS ────────────────────────────
def parse_goal(token: str) -> int | None:
    s = token.strip().lower().replace(" ", "")
    if not s:
        return None
    # dạng có hậu tố: 1k / 1.5k / 2tr / 1m
    m = re.fullmatch(r"(\d+(?:[.,]\d+)?)(k|tr|m)", s)
    if m:
        val = float(m.group(1).replace(",", "."))
        unit = m.group(2)
        val *= 1000 if unit == "k" else 1000000
        return int(val)
    # số thuần, cho phép dấu phân cách nghìn: 1.000 / 1,000 / 1000
    if re.fullmatch(r"\d{1,3}(?:[.,]\d{3})+", s):
        return int(re.sub(r"[.,]", "", s))
    if re.fullmatch(r"\d+", s):
        return int(s)
    return None


def parse_target_and_goal(text: str, kind: str) -> tuple[str | None, int, str | None]:
    """Trả về (target, goal, error)."""
    raw = (text or "").strip().replace("\n", " ")
    parts = raw.split()
    if not parts:
        return None, 0, "Thiếu username/link."
    goal = None
    # số lượng đứng cuối câu
    last = parse_goal(parts[-1])
    if last is not None and len(parts) > 1:
        goal = last
        parts = parts[:-1]
    target = " ".join(parts).strip().strip(",")
    if not target:
        return None, 0, "Thiếu username/link."
    if goal is None:
        goal = {"follow": GOAL_FOLLOW, "like": GOAL_LIKE, "view": GOAL_VIEW}.get(kind, 1000)
    goal = max(1, min(int(goal), MAX_GOAL))
    if kind == "follow":
        if not re.search(r"(tiktok\.com|^@?[A-Za-z0-9_.]{2,})", target):
            return None, 0, "Username TikTok không hợp lệ."
    else:
        is_video = bool(re.search(r"tiktok\.com|/video/|\d{10,}", target))
        if not is_video:
            return None, 0, "Like/View cần link video TikTok (hoặc video ID), không dùng username."
    return target, goal, None


def turnstile_config():
    """Chọn cấu hình Turnstile tối ưu cho Render (không có Chrome)."""
    req = (os.getenv("TIK_TURNSTILE", "auto") or "auto").strip().lower()
    if req not in ("auto", "camoufox", "ez", "ez-service", "capmonster", "off"):
        req = "auto"
    cap_key = (os.getenv("CAPMONSTER_API_KEY", "") or "").strip()
    ez_url = (os.getenv("EZSOLVER_URL", "") or "").strip()
    if req == "auto":
        if cap_key:
            req = "capmonster"
        elif ez_url:
            req = "ez-service"
        else:
            req = "off"
    args = ["--turnstile", req]
    if req == "capmonster" and cap_key:
        args += ["--capmonster-key", cap_key]
    if req == "ez-service" and ez_url:
        args += ["--ezsolver-url", ez_url]
    return req, args


def turnstile_hint(mode: str) -> str:
    if mode == "capmonster":
        return "CapMonster Cloud ✅"
    if mode == "ez-service":
        return "EzSolver service ✅"
    if mode == "off":
        return "OFF (cần TIK_TOKEN/TIK_COOKIE trong env, không thì API trả human_check)"
    return f"{mode} (cần Chrome — Render free không chạy nổi, nên đổi sang capmonster/ez-service/off)"


def read_job_state(jobdir: str) -> dict:
    for name in ("tik_state.json",):
        p = os.path.join(jobdir, name)
        try:
            with open(p, encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    return {}


def summarize_state(state: dict, kind: str):
    """Gộp task theo target, trả (real, api, uniq, any_task)."""
    uniq: dict[str, dict] = {}
    for t in state.values():
        if not isinstance(t, dict):
            continue
        if t.get("kind") and t.get("kind") != kind:
            continue
        tid = t.get("target_id") or t.get("key") or "?"
        real = int(t.get("real_total") or 0)
        api = int(t.get("api_total") or 0)
        row = uniq.setdefault(tid, {"real": 0, "api": 0, "base": None, "cur": None, "username": "", "aweme": ""})
        row["real"] = max(row["real"], real)
        row["api"] += api
        if t.get("username"):
            row["username"] = t["username"]
        if t.get("aweme_id") and not row["aweme"]:
            row["aweme"] = t["aweme_id"]
        if t.get("base_fl") is not None:
            row["base"] = t["base_fl"]
        if t.get("cur_fl") is not None:
            row["cur"] = t["cur_fl"]
    total_real = sum(r["real"] for r in uniq.values())
    total_api = sum(r["api"] for r in uniq.values())
    return total_real, total_api, uniq, len(uniq) > 0


def job_csv_bytes(job: dict, state: dict) -> bytes:
    """CSV chi tiết 1 job + dòng TOTAL."""
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["kind", "provider", "username", "aweme_id", "base", "cur", "delta", "api_total", "real_total", "ok", "note"])
    total_real = 0
    total_api = 0
    for t in state.values():
        if not isinstance(t, dict):
            continue
        base, cur = t.get("base_fl"), t.get("cur_fl")
        delta = (cur - base) if (isinstance(base, int) and isinstance(cur, int)) else ""
        real_v = int(t.get("real_total") or 0)
        api_v = int(t.get("api_total") or 0)
        total_real += real_v
        total_api += api_v
        w.writerow([
            t.get("kind") or job.get("kind") or "",
            t.get("provider") or "",
            t.get("username") or "",
            t.get("aweme_id") or "",
            base if base is not None else "",
            cur if cur is not None else "",
            delta,
            api_v,
            real_v,
            t.get("ok") or 0,
            t.get("note") or "",
        ])
    # Tránh cộng trùng real khi nhiều web cùng target: dùng con số đã gộp
    real_sum, api_sum, _, _ = summarize_state(state, job.get("kind") or "")
    w.writerow([])
    w.writerow(["TOTAL", "", job.get("target") or "", "", "", "", "", api_sum, real_sum, "", f"goal={job.get('goal')}"])
    return buf.getvalue().encode("utf-8-sig")


# ──────────────────────────── JOB ENGINE ────────────────────────────
def build_cmd(job: dict) -> list[str]:
    ts_mode, ts_args = turnstile_config()
    cmd = [
        sys.executable, "-u", TIK_PY,
        "-u", job["target"],
        "-m", job["kind"],
        "--web", "all",
        "-a", "0",
        "--workers", str(max(2, TIK_WORKERS)),
        "--concurrency", str(max(1, TIK_CONCURRENCY)),
        "--pace", str(TIK_PACE),
        "--plain",
        "--turnstile-timeout", os.getenv("TIK_TURNSTILE_TIMEOUT", "60"),
    ]
    cmd += ts_args
    proxies = (SETTINGS.get("proxies") or "").strip()
    if proxies:
        cmd += ["-p", "proxies.txt"]
    else:
        cmd += ["--no-proxy"]
    return cmd


def start_job(job_id: str) -> None:
    err_msg = None
    with _LOCK:
        job = JOBS.get(job_id)
        if not job or job.get("status") != "queued":
            STATE["running"].pop(job_id, None)
            return
        jobdir = os.path.join(JOBS_DIR, str(job_id))
        os.makedirs(jobdir, exist_ok=True)
        proxies = (SETTINGS.get("proxies") or "").strip()
        if proxies:
            try:
                with open(os.path.join(jobdir, "proxies.txt"), "w", encoding="utf-8") as f:
                    f.write(proxies + "\n")
            except Exception:
                pass
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        cmd = build_cmd(job)
        log_path = os.path.join(jobdir, "log.txt")
        try:
            logf = open(log_path, "ab", buffering=0)
            proc = subprocess.Popen(
                cmd, cwd=jobdir, stdin=subprocess.DEVNULL,
                stdout=logf, stderr=subprocess.STDOUT,
                start_new_session=True, env=env,
            )
        except Exception as e:
            job["status"] = "error"
            job["note"] = f"Không khởi động được: {type(e).__name__}: {e}"
            job["finished"] = now_ts()
            save_jobs()
            STATE["running"].pop(job_id, None)
            err_msg = f"❌ Job #{job_id} lỗi khởi động: <code>{html.escape(str(e))}</code>"
        else:
            job["status"] = "running"
            job["started"] = now_ts()
            job["pid"] = proc.pid
            job["log"] = log_path
            save_jobs()
            STATE["running"][job_id] = {"proc": proc, "logf": logf}
            t = threading.Thread(target=monitor_job, args=(job_id, proc), daemon=True, name=f"mon-{job_id}")
            t.start()
            chat_id = job.get("chat_id")
            msg_id = job.get("msg_id")
    if err_msg:
        with _LOCK:
            job = JOBS.get(job_id)
        if job:
            notify_job(job, err_msg)
        dispatch_next()
        return
    if chat_id and msg_id:
        edit_msg(chat_id, msg_id, job_progress_text(job))


def notify_job(job: dict, text: str):
    chat_id = job.get("chat_id")
    if chat_id:
        send_msg(chat_id, text)


def stop_process(proc: subprocess.Popen, timeout: float = 30.0) -> None:
    if proc.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGINT)
    except Exception:
        try:
            proc.send_signal(signal.SIGINT)
        except Exception:
            pass
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            return
        time.sleep(0.4)
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
    except Exception:
        try:
            proc.terminate()
        except Exception:
            pass
    try:
        proc.wait(timeout=8)
    except Exception:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass


def job_progress_text(job: dict) -> str:
    status = job.get("status")
    kind_lbl = {"follow": "Follow", "like": "Like", "view": "View"}.get(job.get("kind"), job.get("kind"))
    icon = {"queued": "🕒", "running": "⏳", "done": "✅", "stopped": "🛑", "error": "❌"}.get(status, "•")
    st_lbl = {"queued": "đang chờ trong hàng đợi", "running": "đang chạy", "done": "đã xong",
              "stopped": "đã dừng", "error": "lỗi"}.get(status, status or "")
    goal = int(job.get("goal") or 0)
    real = int(job.get("real") or 0)
    api = int(job.get("api") or 0)
    pct = min(100, int(real * 100 / goal)) if goal > 0 else 0
    bar_len = 12
    filled = int(bar_len * pct / 100)
    bar = "█" * filled + "░" * (bar_len - filled)
    elapsed = (job.get("finished") or now_ts()) - (job.get("started") or job.get("created") or now_ts())
    lines = [
        f"{icon} <b>Job #{job.get('id')}</b> · {kind_lbl} · <code>{html.escape(str(job.get('target')))}</code>",
        f"🎯 Mục tiêu: <b>{fmt_num(goal)}</b> · {st_lbl}",
        f"📈 Thực tăng: <b>+{fmt_num(real)}</b> ({pct}%)",
        f"{bar}",
        f"📡 API báo: +{fmt_num(api)} · ⏱ {human_dur(elapsed)}",
    ]
    if job.get("note"):
        lines.append(f"📝 {html.escape(str(job.get('note'))[:300])}")
    return "\n".join(lines)


def edit_progress(job: dict, force: bool = False):
    chat_id = job.get("chat_id")
    msg_id = job.get("msg_id")
    if not chat_id or not msg_id:
        return
    last = job.get("_last_edit") or 0
    if not force and now_ts() - last < PROGRESS_EVERY:
        return
    job["_last_edit"] = now_ts()
    edit_msg(chat_id, msg_id, job_progress_text(job))


def monitor_job(job_id: str, proc: subprocess.Popen) -> None:
    jobdir = os.path.join(JOBS_DIR, str(job_id))
    while True:
        with _LOCK:
            job = JOBS.get(job_id)
            if not job:
                break
        rc = proc.poll()
        state = read_job_state(jobdir)
        real, api, uniq, has_task = summarize_state(state, job["kind"])
        with _LOCK:
            job["real"] = real
            job["api"] = api
            if uniq:
                job["details"] = [{"target_id": k, **v} for k, v in list(uniq.items())[:20]]
        elapsed = now_ts() - (job.get("started") or job.get("created") or now_ts())
        goal = int(job.get("goal") or 0)

        # đã bị yêu cầu dừng từ /stop
        if job.get("stop_requested") and rc is None:
            stop_process(proc)
            rc = proc.poll()
        else:
            # tự dừng khi đã tăng đủ
            reached = goal > 0 and real >= goal
            api_fallback = (goal > 0 and real == 0 and api >= goal and elapsed > 180)
            if (reached or api_fallback) and rc is None:
                with _LOCK:
                    job["note"] = "Đã tăng đủ — tự dừng." if reached else "API báo đủ — tự dừng."
                stop_process(proc)
                rc = proc.poll()
            elif rc is None and elapsed > MAX_JOB_HOURS * 3600:
                with _LOCK:
                    job["note"] = f"Hết giờ chạy ({human_dur(MAX_JOB_HOURS * 3600)}) — tự dừng."
                stop_process(proc)
                rc = proc.poll()

        if rc is not None or job.get("stop_requested"):
            finalize_job(job_id, rc)
            break
        edit_progress(job)
        time.sleep(3.0)


def finalize_job(job_id: str, rc: int | None) -> None:
    with _LOCK:
        job = JOBS.get(job_id)
        if not job:
            return
        locked = STATE["running"].pop(job_id, None)
    if locked:
        try:
            locked.get("logf") and locked["logf"].close()
        except Exception:
            pass
    jobdir = os.path.join(JOBS_DIR, str(job_id))
    state = read_job_state(jobdir)
    real, api, uniq, has_task = summarize_state(state, job["kind"])
    elapsed = now_ts() - (job.get("started") or job.get("created") or now_ts())
    goal = int(job.get("goal") or 0)

    if job.get("stop_requested"):
        status = "stopped"
    elif rc != 0 and real == 0 and api == 0:
        status = "error"
        job["note"] = job.get("note") or f"Tiến trình thoát mã {rc}"
    else:
        status = "done"

    with _LOCK:
        job["status"] = status
        job["real"] = real
        job["api"] = api
        job["finished"] = now_ts()
        job["duration"] = elapsed
        if real >= goal > 0 and not job.get("note"):
            job["note"] = "Đã tăng đủ mục tiêu."
        save_jobs()

    # CSV job
    csv_bytes = job_csv_bytes(job, state)
    csv_name = f"ket_qua_job_{job_id}.csv"
    csv_path = os.path.join(jobdir, csv_name)
    try:
        with open(csv_path, "wb") as f:
            f.write(csv_bytes)
        job["csv"] = csv_path
    except Exception:
        pass

    # ghi vào events (tổng hợp all-time)
    with _LOCK:
        EVENTS.append({
            "job_id": job.get("id"),
            "user_id": job.get("user_id"),
            "target": job.get("target"),
            "kind": job.get("kind"),
            "goal": goal,
            "real": real,
            "api": api,
            "status": status,
            "time": job.get("finished"),
            "duration": int(elapsed),
            "accounts": [
                {"target_id": k, "username": v.get("username"), "aweme": v.get("aweme"),
                 "real": v.get("real"), "api": v.get("api")}
                for k, v in uniq.items()
            ],
        })
        save_events()
        save_jobs()

    # cập nhật message tiến độ
    chat_id = job.get("chat_id")
    if chat_id:
        if job.get("msg_id"):
            edit_msg(chat_id, job["msg_id"], job_progress_text(job))
        kind_lbl = {"follow": "Follow", "like": "Like", "view": "View"}.get(job.get("kind"), job.get("kind"))
        done_icon = {"done": "✅", "stopped": "🛑", "error": "❌"}.get(status, "✅")
        txt = (
            f"{done_icon} <b>Job #{job_id} {status}</b> — {kind_lbl} <code>{html.escape(str(job.get('target')))}</code>\n"
            f"🎯 Mục tiêu: <b>{fmt_num(goal)}</b>\n"
            f"📈 Thực tăng: <b>+{fmt_num(real)}</b>\n"
            f"📡 API báo: +{fmt_num(api)}\n"
            f"⏱ {human_dur(elapsed)}"
            + (f"\n📝 {html.escape(str(job.get('note')))}" if job.get("note") else "")
        )
        send_msg(chat_id, txt)
        send_document(chat_id, csv_name, csv_bytes, caption=f"📄 File kết quả Job #{job_id}")

    # giải phóng slot, chạy job tiếp theo trong hàng đợi
    dispatch_next()


DISPATCH_LOCK = threading.Lock()


def dispatch_next() -> None:
    with DISPATCH_LOCK:
        while True:
            with _LOCK:
                if len(STATE["running"]) >= MAX_JOBS:
                    return
                if not STATE["queue"]:
                    return
                job_id = str(STATE["queue"].popleft())
                job = JOBS.get(job_id)
                if not job or job.get("status") != "queued":
                    continue
                # giữ chỗ slot trước khi thread kịp chạy
                STATE["running"].setdefault(job_id, {"proc": None, "logf": None})
            threading.Thread(target=start_job, args=(job_id,), daemon=True).start()


def submit_job(user: dict, chat_id: int, kind: str, target: str, goal: int) -> str | None:
    """Tạo job, trả về thông báo lỗi nếu bị chặn."""
    user_id = int(user.get("id"))
    now = now_ts()
    admin = is_admin(user, user_id)
    with _LOCK:
        active = [j for j in JOBS.values()
                  if int(j.get("user_id") or 0) == user_id and j.get("status") in ("queued", "running")]
        limit = MAX_ACTIVE_ADMIN if admin else MAX_ACTIVE_PER_USER
        if len(active) >= limit:
            return f"⛔ Bạn đang có {len(active)} job chạy/chờ (tối đa {limit}). Đợi xong rồi gửi tiếp nhé."
        if not admin:
            last = STATE["last_submit"].get(user_id, 0)
            if now - last < COOLDOWN_SEC:
                rem = int(COOLDOWN_SEC - (now - last)) + 1
                return f"⏳ User thường phải chờ {COOLDOWN_SEC}s giữa 2 job — còn <b>{rem}s</b>. (Admin dùng liên tục không chờ.)"
            STATE["last_submit"][user_id] = now
        job_id = str(STATE["next_id"])
        STATE["next_id"] += 1
        job = {
            "id": int(job_id),
            "user_id": user_id,
            "chat_id": chat_id,
            "username": user.get("username") or user.get("first_name") or str(user_id),
            "target": target,
            "kind": kind,
            "goal": goal,
            "status": "queued",
            "created": now,
            "real": 0,
            "api": 0,
            "note": "",
        }
        JOBS[job_id] = job
        save_jobs()
        STATE["queue"].append(job_id)
        u = USERS.setdefault(str(user_id), {"id": user_id, "first": now})
        u["jobs"] = int(u.get("jobs") or 0) + 1
        u["last_job"] = now
        save_users()

    wait_note = "Ngay lập tức (admin)" if admin else "Đã ghi nhận"
    msg = send_msg(
        chat_id,
        f"✅ Đã tạo <b>Job #{job_id}</b> — {kind.upper()} <code>{html.escape(target)}</code>\n"
        f"🎯 Mục tiêu: <b>{fmt_num(goal)}</b> · sẽ tự dừng khi tăng đủ.\n"
        f"🕒 {wait_note}. Theo dõi tiến độ tại đây.",
        reply_markup=main_keyboard(),
    )
    if msg:
        with _LOCK:
            job["msg_id"] = msg.get("message_id")
            save_jobs()
    dispatch_next()
    return None


# ──────────────────────────── EXPORT ────────────────────────────
def build_export() -> tuple[str, bytes, str]:
    """CSV tổng hợp mọi tài khoản đã tăng + dòng TOTAL."""
    agg: dict[tuple[str, str], dict] = {}
    for ev in EVENTS:
        if not isinstance(ev, dict):
            continue
        accounts = ev.get("accounts") or []
        if not accounts:
            # job không có state chi tiết -> vẫn ghi nhận theo target
            key = (ev.get("kind") or "", str(ev.get("target") or ""))
            row = agg.setdefault(key, {"username": str(ev.get("target") or ""), "kind": ev.get("kind") or "",
                                        "real": 0, "api": 0, "jobs": 0, "last": 0, "aweme": ""})
            row["real"] += int(ev.get("real") or 0)
            row["api"] += int(ev.get("api") or 0)
            row["jobs"] += 1
            row["last"] = max(row["last"], ev.get("time") or 0)
            continue
        for acc in accounts:
            key = (ev.get("kind") or "", acc.get("target_id") or acc.get("username") or "")
            row = agg.setdefault(key, {"username": acc.get("username") or str(ev.get("target") or ""),
                                        "kind": ev.get("kind") or "", "real": 0, "api": 0, "jobs": 0,
                                        "last": 0, "aweme": acc.get("aweme") or ""})
            row["real"] += int(acc.get("real") or 0)
            row["api"] += int(acc.get("api") or 0)
            row["jobs"] += 1
            row["last"] = max(row["last"], ev.get("time") or 0)
            if acc.get("username"):
                row["username"] = acc.get("username")

    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["tài_khoản", "hành_động", "video_id", "thực_tăng", "api_báo", "số_lần_chạy", "cập_nhật"])
    t_real = t_api = 0
    t_by_kind = {"follow": 0, "like": 0, "view": 0}
    for row in sorted(agg.values(), key=lambda r: (-r["real"], r["username"])):
        w.writerow([
            ("@" + row["username"]) if row["username"] and not str(row["username"]).startswith("@") else (row["username"] or ""),
            row["kind"],
            row["aweme"],
            row["real"],
            row["api"],
            row["jobs"],
            datetime.fromtimestamp(row["last"], VN_TZ).strftime("%Y-%m-%d %H:%M") if row["last"] else "",
        ])
        t_real += row["real"]
        t_api += row["api"]
        if row["kind"] in t_by_kind:
            t_by_kind[row["kind"]] += row["real"]
    w.writerow([])
    w.writerow(["TOTAL", "", "", t_real, t_api, len(EVENTS), ""])
    w.writerow(["TOTAL_FOLLOW", "", "", t_by_kind["follow"], "", "", ""])
    w.writerow(["TOTAL_LIKE", "", "", t_by_kind["like"], "", "", ""])
    w.writerow(["TOTAL_VIEW", "", "", t_by_kind["view"], "", "", ""])

    text = (
        f"📊 <b>TỔNG HỢP TĂNG TRƯỞNG</b>\n"
        f"• Follow: <b>+{fmt_num(t_by_kind['follow'])}</b>\n"
        f"• Like: <b>+{fmt_num(t_by_kind['like'])}</b>\n"
        f"• View: <b>+{fmt_num(t_by_kind['view'])}</b>\n"
        f"🧮 <b>TOTAL thực tăng: +{fmt_num(t_real)}</b> (API báo +{fmt_num(t_api)})\n"
        f"👤 {len(agg)} tài khoản · {len(EVENTS)} job"
    )
    fname = f"tong_hop_tang_truong_{datetime.now(VN_TZ).strftime('%Y%m%d_%H%M%S')}.csv"
    return text, buf.getvalue().encode("utf-8-sig"), fname


# ──────────────────────────── COMMANDS ────────────────────────────
def ask_target(chat_id: int, user_id: int, kind: str):
    STATE["pending"][user_id] = {"kind": kind, "ts": now_ts()}
    default = {"follow": GOAL_FOLLOW, "like": GOAL_LIKE, "view": GOAL_VIEW}[kind]
    ex = {
        "follow": "@username_tiktok 1000",
        "like": "https://www.tiktok.com/@user/video/1234567890123456789 1000",
        "view": "https://www.tiktok.com/@user/video/1234567890123456789 10000",
    }[kind]
    send_msg(
        chat_id,
        f"✍️ Gửi <b>username / link + số lượng</b> cho <b>{kind.upper()}</b>.\n"
        f"Ví dụ: <code>{html.escape(ex)}</code>\n"
        f"(Không ghi số lượng thì mặc định {fmt_num(default)} — tự dừng khi tăng đủ.)",
    )


def handle_target_text(user: dict, chat_id: int, text: str) -> None:
    user_id = int(user.get("id"))
    pending = STATE["pending"].get(user_id)
    if not pending:
        send_msg(chat_id, "Chọn tính năng trên bàn phím hoặc dùng /follow /like /view nhé.", reply_markup=main_keyboard())
        return
    if now_ts() - pending.get("ts", 0) > 600:
        STATE["pending"].pop(user_id, None)
        send_msg(chat_id, "Hết thời gian chờ nhập. Bấm lại nút nhé.", reply_markup=main_keyboard())
        return
    kind = pending["kind"]
    target, goal, err = parse_target_and_goal(text, kind)
    if err:
        send_msg(chat_id, f"❌ {html.escape(err)}")
        return
    STATE["pending"].pop(user_id, None)
    error = submit_job(user, chat_id, kind, target, goal)
    if error:
        send_msg(chat_id, error, reply_markup=main_keyboard())


def handle_command(update: dict, msg: dict, user: dict, chat_id: int, text: str) -> None:
    user_id = int(user.get("id"))
    parts = text.split()
    cmd = parts[0].split("@")[0].lower()
    args = parts[1:]

    if cmd in ("/start",):
        STATE["pending"].pop(user_id, None)
        admin = is_admin(user, user_id)
        send_msg(
            chat_id,
            f"👋 Chào <b>{html.escape(user.get('first_name') or 'bạn')}</b>!\n"
            f"🚀 <b>TikTok Boost Bot</b> — tăng Follow / Like / View đa web, tự dừng khi đủ.\n\n"
            f"Chọn nhanh trên bàn phím bên dưới 👇\n"
            f"Bạn đang là: <b>{'ADMIN (không chờ)' if admin else f'USER (chờ {COOLDOWN_SEC}s giữa các job)'}</b>",
            reply_markup=main_keyboard(),
        )
        return

    if cmd in ("/help", "help"):
        send_msg(
            chat_id,
            "📖 <b>HƯỚNG DẪN</b>\n\n"
            "• <b>📈 Follow</b> — gửi <code>@username 1000</code>\n"
            "• <b>❤️ Like</b> — gửi <code>link video 1000</code>\n"
            "• <b>👁 View</b> — gửi <code>link video 10000</code>\n"
            "• <b>📊 Trạng thái</b> — xem các job đang chạy\n"
            "• <b>🛑 Dừng</b> — dừng job của bạn\n"
            "• <b>📁 Xuất dữ liệu</b> — CSV tổng mọi tài khoản + dòng TOTAL\n"
            "• <code>/export</code>, <code>/status</code>, <code>/jobs</code>, <code>/stop</code>, <code>/id</code>\n\n"
            "🤖 Bot tự dừng khi số thực tăng đạt mục tiêu.\n"
            "⏳ User thường chờ 60s giữa 2 job; ADMIN chạy liên tục.\n"
            "🕘 Giờ hiển thị theo UTC+7.",
            reply_markup=main_keyboard(),
        )
        return

    if cmd in ("/follow", "/like", "/view"):
        kind = cmd[1:]
        STATE["pending"].pop(user_id, None)
        if not args:
            ask_target(chat_id, user_id, kind)
            return
        target, goal, err = parse_target_and_goal(" ".join(args), kind)
        if err:
            send_msg(chat_id, f"❌ {html.escape(err)}")
            return
        error = submit_job(user, chat_id, kind, target, goal)
        if error:
            send_msg(chat_id, error)
        return

    if cmd == "/status":
        with _LOCK:
            js = [j for j in JOBS.values() if j.get("status") in ("queued", "running")]
            running_n = sum(1 for j in js if j.get("status") == "running")
            queued_n = len(js) - running_n
        if not js:
            send_msg(chat_id, "📊 Không có job nào đang chạy.", reply_markup=main_keyboard())
            return
        shown = [j for j in js if int(j.get("user_id") or 0) == user_id or is_admin(user, user_id)]
        if not shown:
            send_msg(chat_id, f"📊 Hệ thống có {running_n} job đang chạy, {queued_n} job chờ.")
            return
        blocks = [job_progress_text(j) for j in shown[:8]]
        send_msg(chat_id, "\n\n".join(blocks), reply_markup=main_keyboard())
        return

    if cmd == "/jobs":
        with _LOCK:
            items = sorted(JOBS.values(), key=lambda j: int(j.get("id") or 0), reverse=True)[:10]
        lines = ["🗂 <b>10 JOB GẦN NHẤT</b>"]
        for j in items:
            if not (is_admin(user, user_id) or int(j.get("user_id") or 0) == user_id):
                continue
            icon = {"done": "✅", "running": "⏳", "queued": "🕒", "stopped": "🛑", "error": "❌"}.get(j.get("status"), "•")
            lines.append(
                f"{icon} #{j.get('id')} · {str(j.get('kind')).upper()} · <code>{html.escape(str(j.get('target'))[:40])}</code> "
                f"+{fmt_num(j.get('real') or 0)}/{fmt_num(j.get('goal') or 0)} ({j.get('status')})"
            )
        if len(lines) == 1:
            lines.append("Chưa có job nào.")
        send_msg(chat_id, "\n".join(lines))
        return

    if cmd == "/stop":
        target_id = args[0] if args else ""
        with _LOCK:
            mine = [j for j in JOBS.values()
                    if j.get("status") in ("queued", "running")
                    and (is_admin(user, user_id) or int(j.get("user_id") or 0) == user_id)
                    and (not target_id or str(j.get("id")) == target_id.lstrip("#") or target_id == "all")]
            if target_id == "all" and not is_admin(user, user_id):
                mine = [j for j in mine if int(j.get("user_id") or 0) == user_id]
            if not mine:
                send_msg(chat_id, "Không có job nào để dừng.")
                return
            for j in mine:
                if j.get("status") == "queued":
                    j["status"] = "stopped"
                    j["finished"] = now_ts()
                    j["note"] = "Đã hủy khi đang chờ."
                    try:
                        STATE["queue"].remove(str(j.get("id")))
                    except Exception:
                        pass
                else:
                    j["stop_requested"] = True
            save_jobs()
            ids = ", ".join(f"#{j.get('id')}" for j in mine)
        send_msg(chat_id, f"🛑 Đang dừng: {ids}")
        return

    if cmd == "/export":
        if len(args) == 1 and args[0].lstrip("#").isdigit():
            with _LOCK:
                j = JOBS.get(args[0].lstrip("#"))
            if j and j.get("csv") and os.path.exists(j["csv"]):
                with open(j["csv"], "rb") as f:
                    send_document(chat_id, os.path.basename(j["csv"]), f.read(), caption=f"📄 Kết quả Job #{j.get('id')}")
                return
            send_msg(chat_id, "Không tìm thấy file của job đó (job chưa xong?).")
            return
        if not EVENTS:
            send_msg(chat_id, "📁 Chưa có dữ liệu tăng nào để xuất. Chạy 1 job xong rồi thử lại nhé.")
            return
        text, data, fname = build_export()
        send_msg(chat_id, text)
        send_document(chat_id, fname, data, caption="📊 Bảng tổng hợp tất cả tài khoản đã tăng (có dòng TOTAL).")
        return

    if cmd == "/id":
        admin = is_admin(user, user_id)
        uname = user.get("username")
        send_msg(
            chat_id,
            f"🪪 <b>ID của bạn:</b> <code>{user_id}</code>\n"
            f"{'👤 @' + html.escape(uname) if uname else ''}\n"
            f"Vai trò: <b>{'ADMIN' if admin else 'USER'}</b>\n"
            f"(Admin thêm ID vào biến <code>ADMIN_IDS</code> trên Render để dùng liên tục.)",
        )
        return

    if cmd == "/settings":
        if not is_admin(user, user_id):
            send_msg(chat_id, "Chỉ admin xem được.")
            return
        ts_mode, _ = turnstile_config()
        proxies_n = len([x for x in (SETTINGS.get("proxies") or "").splitlines() if x.strip()])
        send_msg(
            chat_id,
            "⚙️ <b>CẤU HÌNH</b>\n"
            f"• Turnstile: {html.escape(turnstile_hint(ts_mode))}\n"
            f"• Workers: {TIK_WORKERS} · Concurrency: {TIK_CONCURRENCY} · Pace: {TIK_PACE}\n"
            f"• Max job song song: {MAX_JOBS}\n"
            f"• Cooldown user thường: {COOLDOWN_SEC}s\n"
            f"• Proxy: {proxies_n} dòng\n"
            f"• Token thủ công: {'CÓ' if os.getenv('TIK_TOKEN') else 'KHÔNG'} · Cookie: {'CÓ' if os.getenv('TIK_COOKIE') else 'KHÔNG'}\n"
            f"• DATA_DIR: <code>{html.escape(DATA_DIR)}</code>",
        )
        return

    if cmd == "/setproxy":
        if not is_admin(user, user_id):
            send_msg(chat_id, "Chỉ admin dùng được.")
            return
        body = text[len("/setproxy"):].strip()
        if body.lower() in ("clear", "xoa", "xoá", "off"):
            SETTINGS["proxies"] = ""
            save_settings()
            send_msg(chat_id, "Đã xóa danh sách proxy.")
            return
        lines = [l.strip() for l in body.replace(",", "\n").splitlines() if l.strip()]
        if not lines:
            send_msg(chat_id, "Gửi: <code>/setproxy ip:port</code> mỗi dòng 1 proxy, hoặc <code>/setproxy clear</code>.")
            return
        SETTINGS["proxies"] = "\n".join(lines)
        save_settings()
        send_msg(chat_id, f"Đã lưu {len(lines)} proxy — áp dụng cho job mới.")
        return

    send_msg(chat_id, "Lệnh không hợp lệ. Bấm ❓ Hướng dẫn nhé.", reply_markup=main_keyboard())


# ──────────────────────────── UPDATE ROUTER ────────────────────────────
def handle_update(update: dict) -> None:
    msg = update.get("message") or update.get("edited_message")
    if not msg:
        return
    chat = msg.get("chat") or {}
    chat_id = chat.get("id")
    user = msg.get("from") or {}
    user_id = user.get("id")
    if not chat_id or not user_id:
        return
    if user.get("is_bot"):
        return
    text = (msg.get("text") or "").strip()
    if not text:
        if msg.get("photo") or msg.get("document"):
            send_msg(chat_id, "Mình chỉ nhận tin nhắn chữ (username/link + số lượng) nhé.", reply_markup=main_keyboard())
        return

    touch_user(user)

    # nút bấm
    if text in (BTN_FOLLOW, BTN_LIKE, BTN_VIEW):
        ask_target(chat_id, int(user_id), {BTN_FOLLOW: "follow", BTN_LIKE: "like", BTN_VIEW: "view"}[text])
        return
    if text == BTN_STATUS:
        fake = {"message": {"text": "/status"}}
        handle_command(fake, msg, user, chat_id, "/status")
        return
    if text == BTN_STOP:
        handle_command({}, msg, user, chat_id, "/stop")
        return
    if text == BTN_EXPORT:
        handle_command({}, msg, user, chat_id, "/export")
        return
    if text == BTN_HELP:
        handle_command({}, msg, user, chat_id, "/help")
        return

    if text.startswith("/"):
        handle_command(update, msg, user, chat_id, text)
        return

    # nhập username/link sau khi bấm nút
    handle_target_text(user, chat_id, text)


def polling_loop(stop_event: threading.Event) -> None:
    if not BOT_TOKEN:
        print("⚠️ Thiếu BOT_TOKEN — bot sẽ không nhận tin nhắn.", flush=True)
        return
    offset = 0
    try:
        me = tg("getMe", timeout=15)
        if me:
            print(f"🤖 Bot online: @{me.get('username')}", flush=True)
            try:
                tg("setMyCommands", commands=[
                    {"command": "start", "description": "Bắt đầu"},
                    {"command": "follow", "description": "Tăng Follow: /follow @user 1000"},
                    {"command": "like", "description": "Tăng Like: /like link_video 1000"},
                    {"command": "view", "description": "Tăng View: /view link_video 10000"},
                    {"command": "status", "description": "Xem job đang chạy"},
                    {"command": "stop", "description": "Dừng job"},
                    {"command": "export", "description": "Xuất CSV tổng hợp + TOTAL"},
                    {"command": "help", "description": "Hướng dẫn"},
                    {"command": "id", "description": "Xem ID Telegram của bạn"},
                ])
            except Exception:
                pass
    except Exception:
        pass
    while not stop_event.is_set():
        try:
            r = requests.get(
                f"{TG_API}/getUpdates",
                params={"offset": offset, "timeout": 25, "allowed_updates": json.dumps(["message", "edited_message"])},
                timeout=35,
            )
            data = r.json()
            if not data.get("ok"):
                time.sleep(3)
                continue
            for upd in data.get("result") or []:
                offset = max(offset, int(upd.get("update_id", 0)) + 1)
                try:
                    handle_update(upd)
                except Exception:
                    print("[handle_update] " + traceback.format_exc(), flush=True)
        except requests.exceptions.ReadTimeout:
            continue
        except Exception as e:
            print(f"[polling] {type(e).__name__}: {e}", flush=True)
            time.sleep(3)


# ──────────────────────────── HTTP HEALTH SERVER ────────────────────────────
class HealthHandler(BaseHTTPRequestHandler):
    def _send(self, code: int, body: bytes, ctype: str = "application/json; charset=utf-8"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(body)
        except Exception:
            pass

    def do_GET(self):
        path = (self.path or "/").split("?")[0]
        if path in ("/health", "/healthz", "/ping"):
            with _LOCK:
                running = sum(1 for j in JOBS.values() if j.get("status") == "running")
                queued = sum(1 for j in JOBS.values() if j.get("status") == "queued")
            payload = {
                "ok": True,
                "service": "tikbot",
                "uptime_sec": int(now_ts() - START_TIME),
                "running": running,
                "queued": queued,
                "bot_configured": bool(BOT_TOKEN),
            }
            self._send(200, json.dumps(payload, ensure_ascii=False).encode("utf-8"))
            return
        if path == "/":
            self._send(200, "TikTok Boost Bot đang chạy. Xem /health".encode("utf-8"), "text/plain; charset=utf-8")
            return
        self._send(404, b'{"ok": false, "error": "not found"}')

    def log_message(self, *args):
        pass


def run_health_server():
    try:
        srv = ThreadingHTTPServer(("0.0.0.0", PORT), HealthHandler)
    except OSError as e:
        print(f"⚠️ Không mở được cổng {PORT}: {e} — vẫn chạy bot.", flush=True)
        return
    print(f"🌐 Health server: 0.0.0.0:{PORT}/health", flush=True)
    srv.serve_forever()


def recover_stale_jobs() -> None:
    """Sau khi Render restart, job đang chạy dở bị mất tiến trình -> đánh dấu stopped."""
    with _LOCK:
        for j in JOBS.values():
            if j.get("status") == "running":
                j["status"] = "stopped"
                j["note"] = "Bot restart khi job đang chạy."
                j["finished"] = now_ts()
            elif j.get("status") == "queued":
                STATE["queue"].append(str(j.get("id")))
        save_jobs()
    dispatch_next()


def main() -> int:
    print(f"▶️ TikTok Boost Bot khởi động · DATA_DIR={DATA_DIR} · PORT={PORT}", flush=True)
    ts_mode, _ = turnstile_config()
    print(f"🔐 Turnstile mode: {ts_mode} · MAX_JOBS={MAX_JOBS} · WORKERS={TIK_WORKERS} · CONC={TIK_CONCURRENCY}", flush=True)
    if not BOT_TOKEN:
        print("⚠️ Chưa có BOT_TOKEN trong biến môi trường!", flush=True)
    recover_stale_jobs()
    stop_event = threading.Event()
    threading.Thread(target=polling_loop, args=(stop_event,), daemon=True, name="tg-poll").start()

    def _sig(_sig, _frm):
        stop_event.set()
    try:
        signal.signal(signal.SIGTERM, _sig)
        signal.signal(signal.SIGINT, _sig)
    except Exception:
        pass

    # Render free cần web service mở cổng; chạy ở main thread
    run_health_server()
    stop_event.wait()
    return 0


if __name__ == "__main__":
    sys.exit(main())
