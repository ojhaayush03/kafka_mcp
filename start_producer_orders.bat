@echo off
chcp 65001 >nul
echo Starting Producer for Orders topic...
python scripts\producer.py --topic orders --num 100000
pause
