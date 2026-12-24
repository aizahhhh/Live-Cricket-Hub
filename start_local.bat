@echo off
cd /d "%~dp0"
echo Starting Cricket Live Hub...
echo Open http://127.0.0.1:8000 in your browser once started.
python local_preview.py
pause
