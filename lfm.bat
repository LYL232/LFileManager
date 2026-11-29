@echo off
setlocal
set "LFM_DIR=%~dp0"
where python >nul 2>nul
if %errorlevel% equ 0 (
    python "%LFM_DIR%run.py" %*
) else (
    py -3 "%LFM_DIR%run.py" %*
)
exit /b %errorlevel%
