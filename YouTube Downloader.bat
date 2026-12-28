@echo off
chcp 65001 >nul
title YouTube Downloader
cd /d "%~dp0"
where python >nul 2>nul
if errorlevel 1 (
  echo Python not found. Install Python 3 from https://python.org
  pause
  exit /b 1
)
python -X utf8 "%~dp0youtube_web.py"
if errorlevel 1 (
  echo.
  echo Program exited with an error. See messages above.
  pause
)
