@echo off
chcp 65001 >nul
title وكيل ميكي على جهازك
echo ================================================
echo   وكيل ميكي - بيخلي ميكي يفتح مواقع على جهازك
echo ================================================
echo.

if not exist "%~dp0miki-token.txt" (
  echo الصق مفتاح الجهاز هنا وادوس Enter:
  set /p MIKITOKEN=
  > "%~dp0miki-token.txt" echo %MIKITOKEN%
)

set /p MIKITOKEN=<"%~dp0miki-token.txt"
if "%MIKITOKEN%"=="" (
  echo المفتاح فاضي. شغّل الملف تاني والصق المفتاح.
  pause
  exit /b 1
)

where node >nul 2>nul
if errorlevel 1 (
  echo.
  echo محتاج Node.js مرة واحدة بس. نزّله من https://nodejs.org (زرار LTS)
  echo وبعد ما تخلص، شغّل الملف ده تاني.
  pause
  exit /b 1
)

echo.
echo شغال... سيب الشاشة دي مفتوحة طول ما عايز ميكي يشتغل على جهازك.
node "%~dp0scripts\device-agent-cdp.js" --token=%MIKITOKEN%
pause
