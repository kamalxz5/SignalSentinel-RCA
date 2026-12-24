@echo off
title SignalSentinel RCA - Read-Only Agentic Demo
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0scripts\Start-Server.ps1" -Port 8787 -OpenBrowser
pause
