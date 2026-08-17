@echo off
REM Lanza el driver desde la carpeta del proyecto (donde está config.toml).
REM Doble-clic directo al .exe falla porque la carpeta de trabajo queda en target\release.
cd /d "%~dp0"
echo Iniciando driver SCADA Modbus...
target\release\modbus-driver-pro.exe
echo.
echo El driver se detuvo. Revisa el mensaje de arriba.
pause
