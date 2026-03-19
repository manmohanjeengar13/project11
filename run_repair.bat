@echo off
setlocal
set "PYTHON=%~dp0.venv_upload\Scripts\python.exe"

if not exist "%PYTHON%" (
    echo Missing interpreter: "%PYTHON%"
    exit /b 1
)

"%PYTHON%" "%~dp0repair_tool.py" %*
