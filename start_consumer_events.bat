@echo off
chcp 65001 >nul
echo Starting Consumer for Events topic...
python scripts\consumer2.py --topic events --group events-processor --sleep-ms 50
pause
