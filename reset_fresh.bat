@echo off
setlocal EnableExtensions
pushd "%~dp0"

set "AUTO_YES=0"
if /I "%~1"=="/yes" set "AUTO_YES=1"
if /I "%~1"=="--yes" set "AUTO_YES=1"

echo.
echo Fresh reset will delete local backup state:
echo   - backup_index.db, backup_index.db-wal, backup_index.db-shm
echo   - upload_queue.jsonl
echo   - upload_state.json
echo   - scrape_tracking.json
echo   - temp_downloads\
echo   - queue_archive\
echo   - all __pycache__ folders
echo.
echo It will NOT delete:
echo   - servers.json
echo   - .env
echo   - .venv_scrape / .venv_upload
echo   - your .py and .bat files
echo.

if "%AUTO_YES%"=="0" (
    choice /C YN /N /M "Continue with fresh reset? [Y/N]: "
    if errorlevel 2 (
        echo Cancelled.
        popd
        exit /b 1
    )
)

call :delete_file "backup_index.db"
call :delete_file "backup_index.db-wal"
call :delete_file "backup_index.db-shm"
call :delete_file "upload_queue.jsonl"
call :delete_file "upload_state.json"
call :delete_file "scrape_tracking.json"

call :delete_dir "temp_downloads"
call :delete_dir "queue_archive"

for /d /r %%D in (__pycache__) do (
    if exist "%%~fD" (
        rmdir /s /q "%%~fD" >nul 2>&1
        if exist "%%~fD" (
            echo Failed to remove folder: %%~fD
        ) else (
            echo Removed folder: %%~fD
        )
    )
)

echo.
echo Fresh reset complete.
echo Next steps:
echo   1. run_scrape.bat
echo   2. run_upload.bat
echo.

popd
exit /b 0

:delete_file
if exist "%~1" (
    del /f /q "%~1" >nul 2>&1
    if exist "%~1" (
        echo Failed to remove file: %~1
    ) else (
        echo Removed file: %~1
    )
) else (
    echo Skipped missing file: %~1
)
exit /b 0

:delete_dir
if exist "%~1" (
    rmdir /s /q "%~1" >nul 2>&1
    if exist "%~1" (
        echo Failed to remove folder: %~1
    ) else (
        echo Removed folder: %~1
    )
) else (
    echo Skipped missing folder: %~1
)
exit /b 0
