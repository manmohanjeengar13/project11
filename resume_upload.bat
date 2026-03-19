@echo off
setlocal EnableExtensions
pushd "%~dp0"

if exist "upload.paused" (
    del /f /q "upload.paused" >nul 2>&1
    if exist "upload.paused" (
        echo Failed to remove upload.paused
        popd
        exit /b 1
    )
    echo Upload pause cleared. The uploader can continue.
) else (
    echo No upload pause flag was present.
)

echo.
popd
exit /b 0
