@echo off
chcp 65001 >nul
echo Starting Consumer for Orders topic...
python scripts\consumer.py --topic orders --group orders-processor --sleep-ms 30
pause
