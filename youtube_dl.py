#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""YouTube Downloader — простая программа для скачивания видео и звука с YouTube.

Использует yt-dlp и ffmpeg (должны быть установлены и доступны в PATH).
Если запущен VPN StealthSurf (xray), его локальный HTTP-прокси подхватывается
автоматически. Переопределить прокси можно переменной окружения YTDL_PROXY
(или отключить — YTDL_NO_PROXY=1), папку — переменной YTDL_OUT_DIR.
"""

from __future__ import annotations

import json
import locale
import os
import shutil
import socket
import subprocess
import sys
from pathlib import Path

XRAY_CFG = Path(os.environ.get("APPDATA", "")) / "StealthSurfDesktop" / "run" / "xray.json"
OUT_DIR = Path(os.environ.get("YTDL_OUT_DIR") or (Path.home() / "Downloads" / "YouTube"))

MODES: dict[str, tuple[str, str, str | None]] = {
    "1": ("Видео — лучшее качество (до 4K)", "video", None),
    "2": ("Видео — 1080p", "video", "1080"),
    "3": ("Видео — 720p", "video", "720"),
    "4": ("Видео — 480p", "video", "480"),
    "5": ("Видео — 360p", "video", "360"),
    "6": ("Только звук — MP3 320 kbps", "mp3", "320K"),
    "7": ("Только звук — MP3 192 kbps", "mp3", "192K"),
    "8": ("Только звук — M4A (оригинал, без перекодирования)", "m4a", None),
}

LINE = "=" * 60


def decode_output(data: bytes) -> str:
    """Декодирует вывод yt-dlp: сначала UTF-8, затем системная кодировка."""
    for enc in ("utf-8", locale.getpreferredencoding(False), "cp866"):
        try:
            return data.decode(enc)
        except (UnicodeDecodeError, LookupError):
            continue
    return data.decode("utf-8", errors="replace")


def is_port_open(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def detect_proxy() -> str | None:
    """Возвращает URL локального HTTP-прокси (StealthSurf/xray), если он запущен."""
    explicit = os.environ.get("YTDL_PROXY")
    if explicit:
        return explicit
    if os.environ.get("YTDL_NO_PROXY"):
        return None
    env_proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
    if env_proxy:
        return env_proxy
    try:
        data = json.loads(XRAY_CFG.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    inbounds = data.get("inbounds", [])
    if not isinstance(inbounds, list):
        return None
    for inb in inbounds:
        if not isinstance(inb, dict) or inb.get("protocol") != "http":
            continue
        port = inb.get("port")
        if isinstance(port, int) and is_port_open(port):
            return f"http://127.0.0.1:{port}"
    return None


def print_header(ytdlp: str, proxy: str | None) -> None:
    print(LINE)
    print("  YouTube Downloader")
    print(LINE)
    print(f"  yt-dlp: {ytdlp}")
    if proxy:
        print(f"  Сеть: через VPN-прокси {proxy}")
    else:
        print("  Сеть: напрямую")
        print("  (Если YouTube не открывается — включите VPN StealthSurf и перезапустите.)")
    print(f"  Папка для файлов: {OUT_DIR}")
    print(LINE)


def ask_url(first: str | None = None) -> str | None:
    if first:
        return first.strip()
    while True:
        raw = input("\nВставьте ссылку на видео YouTube (0 — выход): ").strip()
        if raw in ("0", "q", "exit", "выход"):
            return None
        if raw.startswith(("http://", "https://")):
            return raw
        print("  Это не похоже на ссылку. Скопируйте адрес из браузера (начинается с https://).")


def fetch_info(ytdlp: str, proxy: str | None, url: str) -> tuple[str, str] | None:
    """Возвращает (название, длительность) первого видео или None при ошибке."""
    cmd = [
        ytdlp,
        "--simulate",
        "--no-warnings",
        "--playlist-items",
        "1",
        "--print",
        "%(title)s\t%(duration_string)s",
    ]
    if proxy:
        cmd += ["--proxy", proxy]
    cmd.append(url)
    try:
        res = subprocess.run(cmd, capture_output=True, timeout=120)
    except subprocess.TimeoutExpired:
        print("  Не удалось получить информацию: превышено время ожидания.")
        return None
    out = decode_output(res.stdout).strip()
    if res.returncode != 0 or not out:
        err_lines = [line for line in decode_output(res.stderr).splitlines() if line.strip()]
        tail = err_lines[-1] if err_lines else "неизвестная ошибка"
        print("  Не удалось получить информацию о видео.")
        print(f"  Причина: {tail}")
        return None
    first_line = out.splitlines()[0]
    title, _, duration = first_line.partition("\t")
    return title, duration


def ask_playlist(url: str) -> bool:
    if "list=" not in url.lower():
        return False
    ans = input("  Ссылка содержит плейлист. Скачать весь плейлист? [д/Н]: ").strip().lower()
    return ans in ("д", "да", "y", "yes")


def choose_mode() -> str | None:
    print("\nЧто скачать?")
    for key, (label, _, _) in MODES.items():
        print(f"  {key}. {label}")
    print("  0. Назад")
    while True:
        ans = input("Ваш выбор: ").strip()
        if ans == "0":
            return None
        if ans in MODES:
            return ans
        print("  Введите цифру от 1 до 8 или 0.")


def mode_args(key: str) -> list[str]:
    """Аргументы yt-dlp для выбранного режима из MODES (формат видео или звук)."""
    _, kind, value = MODES[key]
    if kind == "video":
        if value is None:
            fmt = "bv*[ext=mp4]+ba[ext=m4a]/bv*+ba/b"
        else:
            fmt = (
                f"bv*[height<={value}][ext=mp4][vcodec^=avc1]+ba[ext=m4a]/"
                f"bv*[height<={value}][ext=mp4]+ba[ext=m4a]/"
                f"bv*[height<={value}]+ba/b[height<={value}]/b"
            )
        return ["-f", fmt, "--merge-output-format", "mp4"]
    if kind == "mp3":
        return ["-x", "--audio-format", "mp3", "--audio-quality", value]
    return ["-f", "ba[ext=m4a]/ba"]


def build_download_cmd(
    ytdlp: str, proxy: str | None, url: str, key: str, playlist: bool
) -> list[str]:
    cmd = [ytdlp, "--no-warnings", "-o", str(OUT_DIR / "%(title)s [%(id)s].%(ext)s")]
    if proxy:
        cmd += ["--proxy", proxy]
    if not playlist:
        cmd += ["--no-playlist"]
    cmd += mode_args(key)
    cmd.append(url)
    return cmd


def download(
    ytdlp: str, proxy: str | None, url: str, key: str, playlist: bool
) -> bool:
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    cmd = build_download_cmd(ytdlp, proxy, url, key, playlist)
    print(f"\n  Скачиваю: {MODES[key][0]}")
    print(f"  Файлы: {OUT_DIR}\n")
    sys.stdout.flush()
    try:
        res = subprocess.run(cmd)
    except KeyboardInterrupt:
        print("\n  Скачивание прервано.")
        return False
    if res.returncode == 0:
        print(f"\n  Готово! Файл сохранён в: {OUT_DIR}")
        return True
    print(f"\n  Ошибка скачивания (код {res.returncode}).")
    print("  Проверьте ссылку и доступ к YouTube (VPN StealthSurf должен быть включён).")
    return False


def main(argv: list[str]) -> int:
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError):
            pass

    ytdlp = shutil.which("yt-dlp")
    ffmpeg = shutil.which("ffmpeg")
    if not ytdlp:
        print("Не найден yt-dlp. Установите: winget install yt-dlp.yt-dlp")
        return 1
    if not ffmpeg:
        print("Не найден ffmpeg (нужен для склейки видео и звука).")
        print("Установите: winget install yt-dlp.FFmpeg")
        return 1

    proxy = detect_proxy()
    print_header(ytdlp, proxy)

    first = argv[1] if len(argv) > 1 and argv[1].startswith("http") else None
    while True:
        try:
            url = ask_url(first)
            first = None
            if url is None:
                print("\nДо свидания!")
                return 0

            print("\n  Получаю информацию о видео...")
            info = fetch_info(ytdlp, proxy, url)
            if info is None:
                continue
            title, duration = info
            shown_duration = f" ({duration})" if duration and duration != "NA" else ""
            print(f"\n  Название: {title}{shown_duration}")

            playlist = ask_playlist(url)
            key = choose_mode()
            if key is None:
                continue
            download(ytdlp, proxy, url, key, playlist)
        except KeyboardInterrupt:
            print("\n\nПрервано пользователем.")
            return 130
        except EOFError:
            print("\nДо свидания!")
            return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
