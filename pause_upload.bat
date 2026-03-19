@echo off
setlocal EnableExtensions
pushd "%~dp0"

if exist "upload.paused" (
    echo Upload pause is already requested.
) else (
    >"upload.paused" echo paused_at=%date% %time%
    echo Created upload pause flag: upload.paused
)

echo The uploader will pause after finishing its current item.
echo Use resume_upload.bat to continue.
echo.

popd
exit /b 0
