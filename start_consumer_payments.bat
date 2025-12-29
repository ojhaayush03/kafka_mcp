@echo off
chcp 65001 >nul
echo Starting Consumer for Payments topic...
python scripts\consumer3.py --topic payments --group payments-processor --sleep-ms 40
pause
