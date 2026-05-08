@echo off
chcp 65001 >nul
title ChatNet — تشغيل سريع

:: الانتقال لمجلد المشروع (حيث يوجد هذا الملف)
cd /d "%~dp0"

echo [ChatNet] جاري تشغيل السيرفر في نافذة منفصلة...
start "ChatNet Server" cmd /k py chat_server_threaded.py

:: انتظار بسيط حتى يكون السيرفر مستعداً لقبول الاتصال
timeout /t 2 /nobreak >nul

echo [ChatNet] جاري فتح واجهة العميل...
start "" py chat_client_v2.py

echo.
echo تم. يمكنك إغلاق هذه النافذة.
timeout /t 3 /nobreak >nul
