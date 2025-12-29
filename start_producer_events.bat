@echo off
chcp 65001 >nul
echo Starting Producer for Events topic...
python scripts\producer1.py --topic events --num 100000
pause
