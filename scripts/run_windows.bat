@echo off
cd /d "%~dp0\.."
where ffmpeg >nul 2>nul
if errorlevel 1 (
    echo [WARN] ffmpeg not found in PATH. Install ffmpeg for MP4 remuxing and metadata probing.
)
python run.py
pause
