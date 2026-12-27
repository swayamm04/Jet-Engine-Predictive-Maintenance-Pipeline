@echo off
setlocal
set KAFKA_HOME=E:\kafka\kafka_2.13-4.3.1
set KAFKA_CONFIG=%KAFKA_HOME%\config\server.properties

echo Formatting KRaft storage if not already formatted...
for /f "delims=" %%i in ('"%KAFKA_HOME%\bin\windows\kafka-storage.bat" random-uuid') do set KAFKA_CLUSTER_ID=%%i
call "%KAFKA_HOME%\bin\windows\kafka-storage.bat" format --standalone -t "%KAFKA_CLUSTER_ID%" -c "%KAFKA_CONFIG%" --ignore-formatted
if errorlevel 1 (
    echo Failed to format Kafka KRaft storage.
    exit /b 1
)

echo Starting Apache Kafka Broker (KRaft mode)...
start "Kafka Broker (KRaft)" cmd /k ""%KAFKA_HOME%\bin\windows\kafka-server-start.bat" "%KAFKA_CONFIG%""

echo.
echo ===================================================
echo Kafka KRaft Broker is now starting in a new window!
echo Wait for "Kafka Server started" before running kafka_producer.py and streaming_inference.py.
echo ===================================================
echo.
