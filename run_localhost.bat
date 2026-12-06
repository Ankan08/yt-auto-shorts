@echo off
cd /d "%~dp0"
echo Starting YT Live -> 9:16 Shorts Generator on http://127.0.0.1:8000 ...
start "" http://127.0.0.1:8000
".venv\Scripts\python.exe" -m shorts_pipeline.cli serve --host 127.0.0.1 --port 8000
pause

