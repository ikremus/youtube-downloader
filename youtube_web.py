#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""YouTube Downloader Web — локальный веб-интерфейс для скачивания с YouTube.

Запускает локальный HTTP-сервер (только stdlib), открывает страницу в браузере.
Умеет: очередь из многих ссылок, параллельные загрузки, прогресс по каждой,
паузу/продолжение с места остановки, продолжение после перезапуска программы.

Использует yt-dlp и ffmpeg из PATH. Прокси StealthSurf (xray) находится
автоматически (как в youtube_dl.py).
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.request
import uuid
import webbrowser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

BASE_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE_DIR))

from youtube_dl import MODES, OUT_DIR, detect_proxy, mode_args  # noqa: E402

DATA_DIR = BASE_DIR / "data"
STATE_FILE = DATA_DIR / "queue.json"
TMP_ROOT = DATA_DIR / "tmp"
UI_FILE = BASE_DIR / "ui.html"

APP_ID = "youtube-downloader-web"
HOST = "127.0.0.1"
DEFAULT_PORT = 8765
PORT_TRIES = 10

ACTIVE = ("downloading", "processing")
UNFINISHED = ("queued", "downloading", "processing")
RESUMABLE = ("paused", "interrupted")
MAX_AUTO_RETRIES = 2  # автоматические повторы при сбое сети/скачивания

PROG_MARK = "##PROG##"
META_MARK = "##META##"
FILE_MARK = "##FILE##"
POST_MARK = "##POST##"

# Windows: дочерние процессы (yt-dlp, ffmpeg, taskkill) не должны открывать
# свои окна консоли, иначе при запуске через pythonw они будут мелькать.
CREATE_NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)

PROGRESS_TEMPLATE = (
    "download:"
    + PROG_MARK
    + "%(progress.status)s|%(progress.downloaded_bytes)s|%(progress.total_bytes)s|"
    "%(progress.total_bytes_estimate)s|%(progress.speed)s|%(progress.eta)s|"
    "%(progress.fragment_index)s|%(progress.fragment_count)s"
)
POST_TEMPLATE = "postprocess:" + POST_MARK + "%(progress.status)s|%(progress.postprocessor)s"
META_TEMPLATE = (
    "before_dl:"
    + META_MARK
    + "%(title)s|%(duration_string)s|%(requested_formats.:.filesize)s|"
    "%(requested_formats.:.filesize_approx)s"
)
FILE_TEMPLATE = "after_move:" + FILE_MARK + "%(filepath)s"

POST_LABELS = {
    "Merger": "Склейка видео и звука…",
    "FFmpegMerger": "Склейка видео и звука…",
    "ExtractAudio": "Конвертация звука…",
    "MoveFiles": "Сохранение файла…",
    "Metadata": "Запись метаданных…",
}
URL_RE = re.compile(r"https?://[^\s<>\"']+")
SAVE_FIELDS = (
    "id",
    "url",
    "mode",
    "playlist",
    "status",
    "title",
    "duration",
    "progress",
    "downloaded",
    "total",
    "filename",
    "files",
    "created",
    "error",
)


def _num(text: str) -> float | None:
    try:
        value = float(text)
    except (TypeError, ValueError):
        return None
    if value != value or value < 0:  # NaN / отрицательные (eta=-1 и т.п.)
        return None
    return value


def _size_list(text: str) -> list[int | None]:
    """Разбирает '[433081, 309288]' (или '[433081, NA]') в список размеров."""
    body = text.strip()
    if body.startswith("[") and body.endswith("]"):
        body = body[1:-1]
    if not body.strip():
        return []
    sizes: list[int | None] = []
    for part in body.split(","):
        n = _num(part.strip())
        sizes.append(int(n) if n is not None and n > 0 else None)
    return sizes


def new_job(url: str, mode: str, playlist: bool) -> dict[str, Any]:
    return {
        "id": uuid.uuid4().hex[:10],
        "url": url,
        "mode": mode,
        "playlist": bool(playlist),
        "status": "queued",
        "title": "",
        "duration": "",
        "progress": 0.0,
        "downloaded": 0,
        "total": 0,
        "speed": 0.0,
        "eta": None,
        "message": "",
        "error": "",
        "filename": "",
        "files": [],
        "created": time.time(),
        "attempts": 0,
        "retry_at": 0.0,
    }


def new_runtime() -> dict[str, Any]:
    return {
        "proc": None,
        "stop": False,
        "run_id": "",
        "log": [],
        "planned": [],
        "finished_bytes": 0,
        "stages_finished": 0,
        "cur_total": 0,
    }


def parse_urls(text: str) -> list[str]:
    urls: list[str] = []
    for match in URL_RE.findall(text):
        url = match.rstrip(".,;)]}>")
        if url not in urls:
            urls.append(url)
    return urls


def build_job_cmd(
    ytdlp: str, url: str, mode: str, playlist: bool, proxy: str | None, tmp_dir: Path
) -> list[str]:
    cmd = [
        ytdlp,
        "--newline",
        "--progress",
        "--progress-delta",
        "0.5",
        "--no-warnings",
        "--color",
        "never",
        "--encoding",
        "utf-8",
        "--continue",
        "--progress-template",
        PROGRESS_TEMPLATE,
        "--progress-template",
        POST_TEMPLATE,
        "--print",
        META_TEMPLATE,
        "--print",
        FILE_TEMPLATE,
        "--no-simulate",
        "-P",
        f"temp:{tmp_dir}",
        "-P",
        f"home:{OUT_DIR}",
        "-o",
        "%(title)s [%(id)s].%(ext)s",
    ]
    if proxy:
        cmd += ["--proxy", proxy]
    cmd += ["--yes-playlist"] if playlist else ["--no-playlist"]
    cmd += mode_args(mode)
    cmd.append(url)
    return cmd


class Manager:
    """Очередь загрузок: планировщик, запуск yt-dlp, прогресс, сохранение состояния."""

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.jobs: list[dict[str, Any]] = []
        self.runtime: dict[str, dict[str, Any]] = {}
        self.parallel = 10
        self.closing = False
        self._load()
        threading.Thread(target=self._sched_loop, daemon=True).start()

    # ---------- состояние ----------

    def _load(self) -> None:
        try:
            data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return
        if not isinstance(data, dict):
            return
        parallel = data.get("parallel")
        if isinstance(parallel, int) and 1 <= parallel <= 10:
            self.parallel = parallel
        jobs = data.get("jobs")
        if not isinstance(jobs, list):
            return
        for raw in jobs:
            if not isinstance(raw, dict) or not isinstance(raw.get("id"), str):
                continue
            if not isinstance(raw.get("url"), str) or not isinstance(raw.get("mode"), str):
                continue
            if raw["mode"] not in MODES:
                continue
            job = new_job(raw["url"], raw["mode"], bool(raw.get("playlist")))
            job["id"] = raw["id"]
            job["title"] = str(raw.get("title") or "")
            job["duration"] = str(raw.get("duration") or "")
            job["filename"] = str(raw.get("filename") or "")
            files = raw.get("files")
            job["files"] = [str(f) for f in files] if isinstance(files, list) else []
            created = raw.get("created")
            if isinstance(created, (int, float)):
                job["created"] = float(created)
            status = raw.get("status")
            if status in ("done", "error"):
                job["status"] = status
                job["error"] = str(raw.get("error") or "")
                progress = raw.get("progress")
                job["progress"] = float(progress) if isinstance(progress, (int, float)) else 0.0
                job["downloaded"] = int(raw.get("downloaded") or 0)
                job["total"] = int(raw.get("total") or 0)
            elif status == "paused":
                job["status"] = "paused"
                progress = raw.get("progress")
                job["progress"] = float(progress) if isinstance(progress, (int, float)) else 0.0
                job["downloaded"] = int(raw.get("downloaded") or 0)
                job["total"] = int(raw.get("total") or 0)
            else:
                job["status"] = "interrupted"
            self.jobs.append(job)
            self.runtime[job["id"]] = new_runtime()

    def _save(self) -> None:
        payload = {
            "parallel": self.parallel,
            "jobs": [{k: job[k] for k in SAVE_FIELDS} for job in self.jobs],
        }
        try:
            DATA_DIR.mkdir(parents=True, exist_ok=True)
            tmp = STATE_FILE.with_suffix(".tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
            os.replace(tmp, STATE_FILE)
        except OSError:
            pass

    def state(self) -> dict[str, Any]:
        with self.lock:
            jobs = []
            for job in self.jobs:
                item = {k: job[k] for k in (
                    "id", "url", "mode", "playlist", "status", "title", "duration",
                    "progress", "downloaded", "total", "speed", "eta", "message",
                    "error", "filename", "files", "created",
                )}
                item["mode_label"] = MODES.get(job["mode"], ("", "", None))[0]
                jobs.append(item)
            counts = {status: 0 for status in (
                "queued", "downloading", "processing", "paused", "interrupted", "done", "error",
            )}
            for job in self.jobs:
                counts[job["status"]] = counts.get(job["status"], 0) + 1
            counts["active"] = counts["downloading"] + counts["processing"]
            counts["resumable"] = counts["paused"] + counts["interrupted"]
            counts["total"] = len(self.jobs)
            return {
                "app": APP_ID,
                "jobs": jobs,
                "parallel": self.parallel,
                "out_dir": str(OUT_DIR),
                "counts": counts,
            }

    def _find(self, job_id: str) -> dict[str, Any] | None:
        for job in self.jobs:
            if job["id"] == job_id:
                return job
        return None

    # ---------- действия ----------

    def add(self, urls: list[str], mode: str, playlist: bool) -> dict[str, Any]:
        added = 0
        duplicates = 0
        with self.lock:
            active_urls = {j["url"] for j in self.jobs if j["status"] not in ("done", "error")}
            for url in urls:
                if url in active_urls:
                    duplicates += 1
                    continue
                job = new_job(url, mode, playlist)
                self.jobs.append(job)
                self.runtime[job["id"]] = new_runtime()
                active_urls.add(url)
                added += 1
            if added:
                self._save()
        return {"added": added, "duplicates": duplicates}

    def pause(self, job_id: str) -> None:
        with self.lock:
            job = self._find(job_id)
            if job is None:
                return
            if job["status"] == "queued":
                job["status"] = "paused"
                job["message"] = ""
                job["retry_at"] = 0.0
                self._save()
                return
            if job["status"] in ACTIVE:
                rt = self.runtime.get(job_id)
                if rt is not None:
                    rt["stop"] = True
                    self._kill_proc(rt.get("proc"))
                job["status"] = "paused"
                job["speed"] = 0.0
                job["eta"] = None
                job["message"] = ""
                self._save()

    def resume(self, job_id: str) -> None:
        with self.lock:
            job = self._find(job_id)
            if job is None:
                return
            if job["status"] in ("paused", "interrupted", "error"):
                job["status"] = "queued"
                job["error"] = ""
                job["message"] = ""
                job["attempts"] = 0
                job["retry_at"] = 0.0
                self._save()

    def restart(self, job_id: str) -> None:
        with self.lock:
            job = self._find(job_id)
            if job is None:
                return
            rt = self.runtime.get(job_id)
            if rt is not None and job["status"] in ACTIVE:
                rt["stop"] = True
                self._kill_proc(rt.get("proc"))
            shutil.rmtree(TMP_ROOT / job_id, ignore_errors=True)
            self.runtime[job_id] = new_runtime()
            job["status"] = "queued"
            job["progress"] = 0.0
            job["downloaded"] = 0
            job["total"] = 0
            job["speed"] = 0.0
            job["eta"] = None
            job["message"] = ""
            job["error"] = ""
            job["filename"] = ""
            job["files"] = []
            job["attempts"] = 0
            job["retry_at"] = 0.0
            self._save()

    def remove(self, job_id: str) -> None:
        with self.lock:
            job = self._find(job_id)
            if job is None:
                return
            rt = self.runtime.pop(job_id, None)
            if rt is not None:
                rt["stop"] = True
                self._kill_proc(rt.get("proc"))
            self.jobs = [j for j in self.jobs if j["id"] != job_id]
            shutil.rmtree(TMP_ROOT / job_id, ignore_errors=True)
            self._save()

    def pause_all(self) -> None:
        with self.lock:
            for job in self.jobs:
                if job["status"] in UNFINISHED:
                    self.pause(job["id"])

    def resume_all(self) -> None:
        with self.lock:
            for job in self.jobs:
                if job["status"] in RESUMABLE:
                    self.resume(job["id"])

    def clear_finished(self) -> None:
        with self.lock:
            self.jobs = [j for j in self.jobs if j["status"] != "done"]
            for jid in [jid for jid in self.runtime if self._find(jid) is None]:
                self.runtime.pop(jid, None)
            self._save()

    def set_parallel(self, value: int) -> None:
        with self.lock:
            self.parallel = max(1, min(10, value))
            self._save()

    def shutdown(self) -> None:
        with self.lock:
            self.closing = True
            for rt in self.runtime.values():
                if rt.get("proc") is not None:
                    rt["stop"] = True
                    self._kill_proc(rt.get("proc"))
            for job in self.jobs:
                if job["status"] in UNFINISHED:
                    job["status"] = "interrupted"
                    job["speed"] = 0.0
                    job["eta"] = None
                    job["message"] = ""
            self._save()

    # ---------- выполнение ----------

    @staticmethod
    def _kill_proc(proc: subprocess.Popen[str] | None) -> None:
        if proc is None or proc.poll() is not None:
            return
        try:
            if os.name == "nt":
                subprocess.run(
                    ["taskkill", "/T", "/F", "/PID", str(proc.pid)],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=10,
                    creationflags=CREATE_NO_WINDOW,
                )
            else:
                proc.terminate()
            proc.wait(timeout=5)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass

    def _sched_loop(self) -> None:
        while not self.closing:
            try:
                with self.lock:
                    active = sum(1 for j in self.jobs if j["status"] in ACTIVE)
                    now = time.time()
                    for job in self.jobs:
                        if active >= self.parallel:
                            break
                        if job["status"] == "queued" and job.get("retry_at", 0.0) <= now:
                            self._launch(job)
                            active += 1
            except Exception:
                pass
            time.sleep(0.25)

    def _launch(self, job: dict[str, Any]) -> None:
        job_id = job["id"]
        job["status"] = "downloading"
        job["progress"] = 0.0
        job["downloaded"] = 0
        job["total"] = 0
        job["speed"] = 0.0
        job["eta"] = None
        job["message"] = ""
        job["error"] = ""
        job["retry_at"] = 0.0
        self.runtime[job_id] = new_runtime()
        threading.Thread(target=self._run, args=(job_id,), daemon=True).start()
        self._save()

    def _run(self, job_id: str) -> None:
        with self.lock:
            job = self._find(job_id)
            if job is None or job["status"] != "downloading":
                return
            rt = self.runtime.get(job_id)
            if rt is None or rt.get("stop"):
                return
            run_id = uuid.uuid4().hex
            rt["run_id"] = run_id
            url = job["url"]
            mode = job["mode"]
            playlist = job["playlist"]

        ytdlp = shutil.which("yt-dlp")
        ffmpeg = shutil.which("ffmpeg")
        if not ytdlp or not ffmpeg:
            self._on_exit(job_id, run_id, 1, "Не найден yt-dlp или ffmpeg")
            return

        tmp_dir = TMP_ROOT / job_id
        try:
            tmp_dir.mkdir(parents=True, exist_ok=True)
            OUT_DIR.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            self._on_exit(job_id, run_id, 1, f"Ошибка доступа к папке: {exc}")
            return

        proxy = detect_proxy()
        cmd = build_job_cmd(ytdlp, url, mode, playlist, proxy, tmp_dir)
        env = dict(os.environ)
        env["PYTHONIOENCODING"] = "utf-8"
        env["PYTHONUTF8"] = "1"
        try:
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                env=env,
                creationflags=CREATE_NO_WINDOW,
            )
        except OSError as exc:
            self._on_exit(job_id, run_id, 1, f"Не удалось запустить yt-dlp: {exc}")
            return

        with self.lock:
            rt = self.runtime.get(job_id)
            if rt is None or rt.get("run_id") != run_id:
                self._kill_proc(proc)
                return
            rt["proc"] = proc
            if rt.get("stop"):
                self._kill_proc(proc)

        assert proc.stdout is not None
        for raw in proc.stdout:
            line = raw.rstrip("\r\n")
            if not line:
                continue
            if line.startswith(META_MARK):
                self._on_meta(job_id, run_id, line[len(META_MARK):])
            elif line.startswith(PROG_MARK):
                self._on_prog(job_id, run_id, line[len(PROG_MARK):])
            elif line.startswith(POST_MARK):
                self._on_post(job_id, run_id, line[len(POST_MARK):])
            elif line.startswith(FILE_MARK):
                self._on_file(job_id, run_id, line[len(FILE_MARK):])
            else:
                self._on_log(job_id, run_id, line)
        rc = proc.wait()
        self._on_exit(job_id, run_id, rc)

    def _active_rt(self, job_id: str, run_id: str) -> tuple[dict[str, Any], dict[str, Any]] | None:
        """Возвращает (job, rt), если запуск актуален и не остановлен."""
        job = self._find(job_id)
        rt = self.runtime.get(job_id)
        if job is None or rt is None or rt.get("run_id") != run_id or rt.get("stop"):
            return None
        return job, rt

    def _on_meta(self, job_id: str, run_id: str, payload: str) -> None:
        parts = payload.rsplit("|", 3)
        if len(parts) != 4:
            return
        title, duration, sizes_s, approx_s = parts
        sizes = _size_list(sizes_s)
        if not sizes or any(s is None for s in sizes):
            sizes = _size_list(approx_s)
        planned = [s for s in sizes if s is not None] if sizes and all(s is not None for s in sizes) else []
        with self.lock:
            found = self._active_rt(job_id, run_id)
            if found is None:
                return
            job, rt = found
            if title and title != "NA":
                job["title"] = title
            job["duration"] = duration if duration and duration != "NA" else ""
            rt["planned"] = planned
            rt["finished_bytes"] = 0
            rt["stages_finished"] = 0
            rt["cur_total"] = 0
            job["progress"] = 0.0
            job["downloaded"] = 0
            job["total"] = sum(planned)
            job["message"] = ""

    def _on_prog(self, job_id: str, run_id: str, payload: str) -> None:
        parts = payload.split("|")
        if len(parts) < 6:
            return
        status = parts[0]
        downloaded = _num(parts[1]) or 0.0
        total = _num(parts[2])
        estimate = _num(parts[3])
        speed = _num(parts[4])
        eta = _num(parts[5])
        frag_i = _num(parts[6]) if len(parts) > 6 else None
        frag_c = _num(parts[7]) if len(parts) > 7 else None

        with self.lock:
            found = self._active_rt(job_id, run_id)
            if found is None:
                return
            job, rt = found
            planned: list[int] = rt["planned"]
            finished = int(rt["finished_bytes"])

            if status == "downloading":
                if total or estimate:
                    rt["cur_total"] = int(total or estimate or 0)
                cur_total = int(rt["cur_total"])
                idx = int(rt["stages_finished"])
                if planned and idx < len(planned):
                    total_all = sum(planned)
                    done_before = sum(planned[:idx])
                    done = done_before + min(int(downloaded), planned[idx])
                    pct = done / total_all * 100 if total_all else 0.0
                elif cur_total:
                    total_all = finished + cur_total
                    done = finished + min(int(downloaded), cur_total)
                    pct = done / total_all * 100 if total_all else 0.0
                elif frag_i is not None and frag_c:
                    pct = frag_i / frag_c * 100
                    done = finished + int(downloaded)
                    total_all = 0
                else:
                    pct = job["progress"]
                    done = finished + int(downloaded)
                    total_all = 0
                job["progress"] = min(99.0, max(0.0, pct))
                job["downloaded"] = int(done)
                job["total"] = int(total_all)
                job["speed"] = speed or 0.0
                job["eta"] = eta
                job["message"] = ""
                if job["status"] == "processing":
                    job["status"] = "downloading"
            elif status == "finished":
                cur_total = int(total or estimate or rt["cur_total"] or downloaded)
                rt["finished_bytes"] = finished + cur_total
                rt["cur_total"] = 0
                rt["stages_finished"] = int(rt["stages_finished"]) + 1
                idx = int(rt["stages_finished"])
                if planned and idx <= len(planned):
                    total_all = sum(planned)
                    done = min(sum(planned[:idx]), total_all)
                    pct = done / total_all * 100 if total_all else 99.0
                    job["downloaded"] = int(done)
                    job["total"] = int(total_all)
                else:
                    pct = 99.0
                    job["downloaded"] = int(rt["finished_bytes"])
                if planned and idx >= len(planned):
                    job["message"] = "Обработка…"
                job["progress"] = min(99.0, max(job["progress"], pct))
                job["speed"] = 0.0
                job["eta"] = None

    def _on_post(self, job_id: str, run_id: str, payload: str) -> None:
        action, _, name = payload.partition("|")
        with self.lock:
            found = self._active_rt(job_id, run_id)
            if found is None:
                return
            job, _ = found
            if action == "started":
                job["status"] = "processing"
                job["message"] = POST_LABELS.get(name, "Обработка…")
                job["speed"] = 0.0
                job["eta"] = None

    def _on_file(self, job_id: str, run_id: str, payload: str) -> None:
        path = payload.strip()
        if not path:
            return
        with self.lock:
            found = self._active_rt(job_id, run_id)
            if found is None:
                return
            job, _ = found
            job["files"].append(path)
            job["filename"] = path

    def _on_log(self, job_id: str, run_id: str, line: str) -> None:
        with self.lock:
            found = self._active_rt(job_id, run_id)
            if found is None:
                return
            _, rt = found
            log: list[str] = rt["log"]
            log.append(line)
            if len(log) > 40:
                del log[: len(log) - 40]

    @staticmethod
    def _extract_error(log: list[str], rc: int, fallback: str = "") -> str:
        for line in reversed(log):
            text = line.strip()
            if "ERROR:" in text:
                return text.split("ERROR:", 1)[1].strip()[:400]
        if fallback:
            return fallback
        if log:
            return log[-1].strip()[:400]
        return f"yt-dlp завершился с кодом {rc}"

    def _on_exit(self, job_id: str, run_id: str, rc: int, fallback: str = "") -> None:
        with self.lock:
            rt = self.runtime.get(job_id)
            job = self._find(job_id)
            if rt is None or rt.get("run_id") != run_id:
                return
            rt["proc"] = None
            if job is None:
                return
            rt["run_id"] = ""
            if job["status"] == "paused" or rt.get("stop"):
                job["status"] = "interrupted" if self.closing else "paused"
                job["speed"] = 0.0
                job["eta"] = None
                job["message"] = ""
            elif rc == 0:
                job["status"] = "done"
                job["progress"] = 100.0
                job["speed"] = 0.0
                job["eta"] = None
                job["message"] = ""
                job["attempts"] = 0
                if job["total"]:
                    job["downloaded"] = max(job["downloaded"], job["total"])
                shutil.rmtree(TMP_ROOT / job_id, ignore_errors=True)
            else:
                attempts = int(job.get("attempts", 0)) + 1
                job["attempts"] = attempts
                job["speed"] = 0.0
                job["eta"] = None
                if attempts <= MAX_AUTO_RETRIES and not self.closing:
                    job["status"] = "queued"
                    job["retry_at"] = time.time() + 4.0 * attempts
                    job["message"] = (
                        f"Сбой загрузки — автоматический повтор {attempts} из {MAX_AUTO_RETRIES}…"
                    )
                    job["error"] = ""
                else:
                    job["status"] = "error"
                    job["message"] = ""
                    job["error"] = self._extract_error(rt.get("log") or [], rc, fallback)
            self._save()


class Handler(BaseHTTPRequestHandler):
    server_version = "YouTubeDownloader/1.0"
    manager: Manager

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    def _send(self, code: int, body: bytes, ctype: str) -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, data: Any, code: int = 200) -> None:
        body = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self._send(code, body, "application/json; charset=utf-8")

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        if path in ("/", "/index.html"):
            try:
                body = UI_FILE.read_bytes()
            except OSError:
                self._send(500, "ui.html не найден рядом с youtube_web.py".encode(), "text/plain; charset=utf-8")
                return
            self._send(200, body, "text/html; charset=utf-8")
        elif path == "/api/state":
            self._json(self.manager.state())
        elif path == "/api/ping":
            self._json({"app": APP_ID})
        else:
            self._send(404, b"not found", "text/plain")

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        try:
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            data = json.loads(raw.decode("utf-8")) if raw else {}
            if not isinstance(data, dict):
                data = {}
        except (ValueError, OSError):
            self._json({"error": "Некорректный запрос"}, 400)
            return

        m = self.manager
        job_id = str(data.get("id") or "")
        if path == "/api/add":
            urls = parse_urls(str(data.get("urls") or ""))
            mode = str(data.get("mode") or "1")
            playlist = bool(data.get("playlist"))
            if mode not in MODES:
                mode = "1"
            if not urls:
                self._json({"error": "Не найдено ни одной ссылки http(s)://"}, 400)
                return
            self._json(m.add(urls, mode, playlist))
        elif path == "/api/pause":
            m.pause(job_id)
            self._json(m.state())
        elif path == "/api/resume":
            m.resume(job_id)
            self._json(m.state())
        elif path == "/api/restart":
            m.restart(job_id)
            self._json(m.state())
        elif path == "/api/remove":
            m.remove(job_id)
            self._json(m.state())
        elif path == "/api/pause_all":
            m.pause_all()
            self._json(m.state())
        elif path == "/api/resume_all":
            m.resume_all()
            self._json(m.state())
        elif path == "/api/clear_finished":
            m.clear_finished()
            self._json(m.state())
        elif path == "/api/set_parallel":
            try:
                value = int(data.get("value"))
            except (TypeError, ValueError):
                self._json({"error": "Некорректное значение"}, 400)
                return
            m.set_parallel(value)
            self._json(m.state())
        elif path == "/api/open_folder":
            try:
                OUT_DIR.mkdir(parents=True, exist_ok=True)
                if os.name == "nt":
                    os.startfile(str(OUT_DIR))  # noqa: S606
                else:
                    webbrowser.open(OUT_DIR.as_uri())
            except OSError as exc:
                self._json({"error": str(exc)}, 500)
                return
            self._json({"ok": True})
        elif path == "/api/shutdown":
            # Кнопка «Завершить работу» в интерфейсе. Менеджер корректно
            # приостановит активные загрузки и сохранит очередь.
            self._json({"ok": True})
            threading.Thread(target=self.server.shutdown, daemon=True).start()
        else:
            self._send(404, b"not found", "text/plain")


class Server(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = False


def _existing_instance(port: int) -> bool:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(f"http://{HOST}:{port}/api/ping", timeout=1) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return isinstance(data, dict) and data.get("app") == APP_ID
    except Exception:
        return False


def _bind_server() -> tuple[Server | None, int, bool]:
    """Возвращает (сервер, порт, уже_запущено)."""
    for port in range(DEFAULT_PORT, DEFAULT_PORT + PORT_TRIES):
        try:
            httpd = Server((HOST, port), Handler)
            return httpd, port, False
        except OSError:
            if _existing_instance(port):
                return None, port, True
    return None, DEFAULT_PORT, False


def _gui_message(text: str, title: str = "YouTube Downloader") -> None:
    """Показывает окно с сообщением об ошибке (когда консоли нет — запуск через pythonw)."""
    if os.name != "nt":
        return
    try:
        import ctypes

        ctypes.windll.user32.MessageBoxW(None, text, title, 0x10)  # MB_ICONERROR
    except Exception:
        pass


def _fatal(message: str) -> int:
    """Сообщает об ошибке запуска: в консоль/лог и, если консоли нет, отдельным окном."""
    try:
        print(message)
    except Exception:
        pass
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        (DATA_DIR / "startup-error.log").write_text(
            time.strftime("%Y-%m-%d %H:%M:%S") + "\n" + message + "\n",
            encoding="utf-8",
        )
    except OSError:
        pass
    # pythonw.exe не имеет консоли: stdout/stderr равны None. Без окна пользователь
    # не увидел бы причину, почему программа не открылась.
    if sys.stdout is None or sys.stderr is None:
        _gui_message(message)
    return 1


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError):
            pass

    missing = [name for name in ("yt-dlp", "ffmpeg") if not shutil.which(name)]
    if missing:
        return _fatal(
            "Не найдены: " + ", ".join(missing) + "\n\n"
            "Установите: winget install yt-dlp.yt-dlp yt-dlp.FFmpeg"
        )

    if not UI_FILE.exists():
        return _fatal(f"Не найден файл интерфейса: {UI_FILE}")

    httpd, port, already = _bind_server()
    url = f"http://{HOST}:{port}/"
    if already:
        print("Программа уже запущена — открываю окно в браузере.")
        webbrowser.open(url)
        return 0
    if httpd is None:
        return _fatal("Не удалось найти свободный порт для запуска.")

    manager = Manager()
    Handler.manager = manager
    print("=" * 60)
    print("  YouTube Downloader — веб-интерфейс")
    print("=" * 60)
    print(f"  Адрес: {url}")
    print("  Окно браузера откроется автоматически.")
    print("  Не закрывайте это окно, пока идёт скачивание.")
    print("  Можно свернуть его в панель задач.")
    print("  Если закрыть окно — недокачанные файлы можно будет")
    print("  продолжить при следующем запуске программы.")
    print("=" * 60)
    if not os.environ.get("YTDL_NO_BROWSER"):
        try:
            webbrowser.open(url)
        except Exception:
            pass
    try:
        httpd.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        print("\nОстановка…")
    finally:
        manager.shutdown()
        httpd.server_close()
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception:
        import traceback

        raise SystemExit(_fatal("Непредвиденная ошибка при запуске:\n\n" + traceback.format_exc()))
