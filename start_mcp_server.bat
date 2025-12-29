@echo off
chcp 65001 >nul
echo Starting KafkaIQ MCP Server...
chcp 65001 && python mcp_server.py http
pause
