"""Archived Page Story cleanup, isolated from the existing Page Post endpoints."""

import asyncio
import re
import secrets
import time
from typing import Any

import httpx
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field

GRAPH = "https://graph.facebook.com/v27.0"
ID = re.compile(r"^[0-9]{1,30}$")
POST_ID = re.compile(r"^[0-9]{1,25}(?:_[0-9]{1,30})?$")
RATE_CODES = {4, 17, 32, 613, 80001}
STORY_JOBS: dict[str, dict[str, Any]] = {}
ACTIVE_PAGES: set[str] = set()
DELETE_SLOTS = asyncio.Semaphore(3)  # Shared across jobs and browser devices.
templates = Jinja2Templates(directory="templates")


class StoryDeleteRequest(BaseModel):
    session_id: str
    page_id: str
    media_ids: list[str] = Field(default_factory=list, max_length=100)
    automatic: bool = False
    dry_run: bool = False
    delay_ms: int = Field(default=800, ge=300, le=60000)
    concurrency: int = Field(default=3, ge=1, le=3)


class MetaFailure(Exception):
    def __init__(self, message: str, code: int | None = None):
        self.message, self.code = message, code
        super().__init__(message)


def usage_percent(headers: httpx.Headers) -> int:
    import json

    worst = 0
    for name in ("x-app-usage", "x-page-usage", "x-business-use-case-usage"):
        raw = headers.get(name)
        if not raw:
            continue
        try:
            value = json.loads(raw)
            blocks = [value]
            if isinstance(value, dict):
                blocks.extend(item for group in value.values() if isinstance(group, list) for item in group)
            for block in blocks:
                if isinstance(block, dict):
                    for key in ("call_count", "total_time", "total_cputime"):
                        number = block.get(key)
                        if isinstance(number, (int, float)):
                            worst = max(worst, int(number))
        except (ValueError, TypeError):
            continue
    return worst


def safe_error(data: Any, token: str) -> tuple[str, int | None]:
    error = data.get("error") if isinstance(data, dict) else None
    if not isinstance(error, dict):
        return "Meta tidak mengonfirmasi permintaan.", None
    message = str(error.get("message") or "Meta menolak permintaan.")
    message = message.replace(token, "[TOKEN]")
    message = re.sub(r"(?i)(?:access_token|bearer)\s*[=: ]\s*[^\s,;]+", "[TOKEN]", message)
    code = error.get("code")
    return message[:350], code if type(code) is int else None


def page_from_session(sessions: dict, session_id: str, page_id: str):
    session = sessions.get(session_id)
    if not session:
        raise HTTPException(404, "Sesi habis. Masukkan token lagi.")
    page = next((item for item in session["pages"] if str(item.get("id")) == page_id), None)
    if not page or not page.get("access_token"):
        raise HTTPException(400, "Fanpage tidak tersedia untuk token ini.")
    return session, page


async def fetch_story_batch(client: httpx.AsyncClient, page_id: str, token: str):
    """Read only the first page; deletion makes the next archives move to the front."""
    for limit in (100, 25, 10, 5):
        try:
            response = await client.get(f"{GRAPH}/{page_id}/stories", params={
                "status": "ARCHIVED", "limit": limit,
                "fields": "post_id,status,media_id,media_type,creation_time",
            }, headers={"Authorization": f"Bearer {token}"})
            data = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise MetaFailure("Koneksi atau respons Meta gagal saat membaca arsip.") from exc
        if not response.is_success or (isinstance(data, dict) and data.get("error")):
            message, code = safe_error(data, token)
            if "reduce the amount of data" in message.lower() and limit > 5 and code not in RATE_CODES:
                continue
            raise MetaFailure(message, code)
        if not isinstance(data, dict) or not isinstance(data.get("data"), list):
            raise MetaFailure("Daftar Story dari Meta tidak valid.")
        unique: dict[str, dict] = {}
        for item in data["data"]:
            if not isinstance(item, dict):
                continue
            media_id, post_id = item.get("media_id"), item.get("post_id")
            media_type = str(item.get("media_type", "")).lower()
            if (str(item.get("status", "")).upper() == "ARCHIVED"
                    and isinstance(media_id, str) and ID.fullmatch(media_id)
                    and isinstance(post_id, str) and POST_ID.fullmatch(post_id)
                    and media_type in ("photo", "video")):
                unique[media_id] = {"media_id": media_id, "post_id": post_id,
                                    "media_type": media_type, "creation_time": item.get("creation_time")}
        has_more = bool((data.get("paging") or {}).get("next"))
        if not unique and data["data"]:
            raise MetaFailure("Meta mengembalikan Story tanpa media arsip yang valid. Periksa data sebelum melanjutkan.")
        if not unique and has_more:
            raise MetaFailure("Halaman kosong tetapi Meta masih memiliki halaman lanjut. Arsip belum selesai.")
        return list(unique.values()), has_more, usage_percent(response.headers)
    raise MetaFailure("Meta menolak halaman Story terkecil.")


async def run_story_job(job: dict, first_batch: list[dict], token: str):
    page_id = job["page_id"]
    seen_success: set[str] = set()
    seen_failed: set[str] = set()
    consecutive_failures = 0
    batch = first_batch
    async def remove(client: httpx.AsyncClient, story: dict):
        async with DELETE_SLOTS:
            try:
                response = await client.delete(f"{GRAPH}/{story['media_id']}",
                                               headers={"Authorization": f"Bearer {token}"})
                data = response.json()
                success = response.is_success and isinstance(data, dict) and data.get("success") is True
                message, code = safe_error(data, token) if not success else (None, None)
                return {"media_id": story["media_id"], "post_id": story["post_id"],
                        "success": success, "error": message, "code": code,
                        "usage": usage_percent(response.headers)}
            except (httpx.HTTPError, ValueError):
                return {"media_id": story["media_id"], "post_id": story["post_id"],
                        "success": False, "error": "Respons DELETE tidak diketahui. Periksa arsip sebelum mengulang.",
                        "code": None, "usage": 0}
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            while batch and not job["stop"]:
                job["total_seen"] += len(batch)
                offset = 0
                while offset < len(batch):
                    if job["stop"]:
                        break
                    if job["dry_run"]:
                        wave = batch[offset:]
                        results = [{"media_id": story["media_id"], "post_id": story["post_id"],
                                    "success": True, "dry_run": True, "error": None, "code": None, "usage": 0}
                                   for story in wave]
                    else:
                        current = job["current_usage"]
                        width = min(job["max_concurrency"], 1 if current >= 70 else 2 if current >= 50 else 3)
                        wave = batch[offset:offset + width]
                        results = await asyncio.gather(*(remove(client, story) for story in wave))
                        job["active_concurrency"] = width
                    offset += len(wave)
                    for result in results:
                        job["results"].append(result)
                        job["completed"] += 1
                        if result["success"]:
                            job["success"] += 1
                            consecutive_failures = 0
                            if not job["dry_run"]:
                                seen_success.add(result["media_id"])
                        elif result["code"] in RATE_CODES:
                            job["rate_limited"] += 1
                            job["stop"] = True
                            job["note"] = f"Meta membatasi kuota (kode {result['code']}). Lanjutkan setelah pulih."
                        else:
                            job["failed"] += 1
                            consecutive_failures += 1
                            seen_failed.add(result["media_id"])
                            job["note"] = "Satu Story gagal; melanjutkan Story lain. Periksa laporan CSV setelah selesai."
                            if consecutive_failures >= 3:
                                job["stop"] = True
                                job["note"] = "Tiga Story berturut-turut gagal. Proses dihentikan agar tidak membuang kuota; periksa laporan CSV."
                    if job["stop"]:
                        break
                    observed_usage = max((result["usage"] for result in results), default=0)
                    if observed_usage:
                        job["current_usage"] = observed_usage
                    usage = job["current_usage"]
                    job["usage"] = max(job["usage"], usage)
                    if job["dry_run"]:
                        continue
                    if usage >= 90:
                        job["note"] = "Pemakaian kuota Meta tinggi; jeda 60 detik."
                        for _ in range(60):
                            if job["stop"]:
                                break
                            await asyncio.sleep(1)
                    else:
                        await asyncio.sleep(max(job["delay_ms"] / 1000, 2 if usage >= 70 else 0))
                if job["stop"] or not job["automatic"] or job["dry_run"]:
                    break
                await asyncio.sleep(1)
                next_batch, has_more, next_usage = await fetch_story_batch(client, page_id, token)
                if next_usage:
                    job["current_usage"] = next_usage
                if any(item["media_id"] in seen_success for item in next_batch):
                    raise MetaFailure("Story yang dihapus masih muncul di Meta. Periksa arsip sebelum melanjutkan.")
                batch = [item for item in next_batch if item["media_id"] not in seen_failed]
                if next_batch and not batch:
                    job["note"] = "Story yang tersisa pada halaman ini gagal dihapus. Muat ulang arsip dan periksa laporan CSV."
                    break
                if not batch and has_more:
                    raise MetaFailure("Arsip belum habis tetapi halaman Meta kosong.")
        job["status"] = "stopped" if job["stop"] else "partial" if job["failed"] else "completed"
        if job["status"] == "partial" and job["note"].startswith("Satu Story gagal"):
            job["note"] = f"Selesai sebagian: {job['success']} berhasil, {job['failed']} gagal. Periksa laporan CSV; Story gagal masih ada di arsip."
        elif job["status"] == "completed":
            job["note"] = f"Selesai: {job['success']} {'disimulasikan' if job['dry_run'] else 'berhasil dihapus'}."
    except MetaFailure as exc:
        job["note"] = exc.message
        job["status"] = "rate_limited" if exc.code in RATE_CODES else "error"
    except Exception:
        job["note"] = "Proses berhenti karena kesalahan server. Periksa arsip sebelum mengulang."
        job["status"] = "error"
    finally:
        if job["status"] == "stopped" and job["rate_limited"]:
            job["status"] = "rate_limited"
        ACTIVE_PAGES.discard(page_id)


def mount_story_routes(app, sessions: dict):
    router = APIRouter()

    @router.get("/stories", response_class=HTMLResponse)
    async def stories_page(request: Request):
        return templates.TemplateResponse("stories.html", {"request": request})

    @router.get("/api/story-batch/{session_id}/{page_id}")
    async def load_story_batch(session_id: str, page_id: str):
        session, page = page_from_session(sessions, session_id, page_id)
        try:
            async with httpx.AsyncClient(timeout=30.0) as client:
                stories, has_more, usage = await fetch_story_batch(client, page_id, page["access_token"])
        except MetaFailure as exc:
            raise HTTPException(429 if exc.code in RATE_CODES else 502,
                                {"message": exc.message, "code": exc.code}) from exc
        session.setdefault("story_batches", {})[page_id] = {item["media_id"]: item for item in stories}
        session.setdefault("story_usage", {})[page_id] = usage
        return {"stories": stories, "has_more": has_more, "usage": usage}

    @router.post("/api/story-delete")
    async def start_story_delete(req: StoryDeleteRequest):
        session, page = page_from_session(sessions, req.session_id, req.page_id)
        known = session.get("story_batches", {}).get(req.page_id, {})
        ids = req.media_ids or list(known)
        if not ids or len(ids) > 100 or len(ids) != len(set(ids)) or any(media_id not in known for media_id in ids):
            raise HTTPException(400, "Muat batch Story arsip dan pilih ID yang valid dahulu.")
        if req.page_id in ACTIVE_PAGES:
            raise HTTPException(409, "Fanpage ini sedang diproses dari perangkat lain.")
        ACTIVE_PAGES.add(req.page_id)
        job_id = secrets.token_urlsafe(24)
        job = {"job_id": job_id, "page_id": req.page_id, "status": "running", "automatic": req.automatic,
               "total_seen": 0, "completed": 0, "success": 0, "failed": 0, "rate_limited": 0,
               "note": "", "stop": False, "results": [], "created": time.time(),
               "dry_run": req.dry_run, "delay_ms": req.delay_ms, "usage": 0,
               "current_usage": session.get("story_usage", {}).get(req.page_id, 0),
               "max_concurrency": req.concurrency, "active_concurrency": 0}
        STORY_JOBS[job_id] = job
        asyncio.create_task(run_story_job(job, [known[media_id] for media_id in ids], page["access_token"]))
        return {"job_id": job_id, "status": "running"}

    @router.get("/api/story-delete/progress/{job_id}")
    async def story_progress(job_id: str):
        job = STORY_JOBS.get(job_id)
        if not job:
            raise HTTPException(404, "Job tidak ditemukan; server mungkin telah dimulai ulang.")
        return {key: value for key, value in job.items() if key not in ("page_id", "stop")}

    @router.post("/api/story-delete/stop/{job_id}")
    async def stop_story_job(job_id: str):
        job = STORY_JOBS.get(job_id)
        if not job:
            raise HTTPException(404, "Job tidak ditemukan.")
        job["stop"] = True
        job["note"] = "Dihentikan setelah permintaan yang sedang berjalan selesai."
        return {"ok": True}

    app.include_router(router)
