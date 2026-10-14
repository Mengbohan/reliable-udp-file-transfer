@echo off
chcp 65001 >nul
cd /d "%~dp0"
if exist ".venv\Scripts\python.exe" (
  ".venv\Scripts\python.exe" -c "import sys; assert sys.version_info >= (3,10)" >nul 2>&1
  if not errorlevel 1 goto venv
)
py -3 -c "import sys; assert sys.version_info >= (3,10)" >nul 2>&1
if not errorlevel 1 goto launcher
python -c "import sys; assert sys.version_info >= (3,10)" >nul 2>&1
if not errorlevel 1 goto systempython
echo 请先安装 Python 3.10 或更新版本，然后重新运行本文件。
pause
exit /b 1
:venv
".venv\Scripts\python.exe" lan.py %*
goto finish
:launcher
py -3 lan.py %*
goto finish
:systempython
python lan.py %*
:finish
set "run_exit=%errorlevel%"
pause
exit /b %run_exit%
