@echo off
REM ======================================================================
REM  Pipeline complet : collecte -> streaming (bronze) -> Spark SQL
REM  (silver/gold) -> MLlib -> API FastAPI + Streamlit (fenetres separees)
REM  Usage : run_all.bat                  (pipeline + application)
REM          run_all.bat --pipeline-only  (pipeline seul)
REM ======================================================================
setlocal
chcp 65001 > nul
cd /d "%~dp0"
set PYTHONIOENCODING=utf-8
if not defined HADOOP_HOME set HADOOP_HOME=C:\hadoop
set PATH=%HADOOP_HOME%\bin;%PATH%

REM Interpreteur : .venv du projet (ou VENV_PY si defini)
if defined VENV_PY (set PY=%VENV_PY%) else (set PY=.venv\Scripts\python.exe)
if not exist "%PY%" (
    where python > nul 2>&1 || (echo [run_all] ERREUR : Python introuvable. Installez Python 3.11 puis relancez. & goto :erreur)
    echo [run_all] Creation du venv .venv ...
    python -m venv .venv || goto :erreur
    set PY=.venv\Scripts\python.exe
    .venv\Scripts\python.exe -m pip install --upgrade pip
    .venv\Scripts\python.exe -m pip install -r requirements.txt || goto :erreur
)
REM Verification des prerequis (Python 3.10+, Java 17, winutils) : arret avec un message clair sinon
"%PY%" scripts\check_env.py || goto :erreur

echo.
echo === 1/5 Collecte (data.gov.ma) ===
"%PY%" scripts\download_data.py || goto :erreur

echo.
echo === 2/5 Streaming : publication des lots + ingestion bronze ===
"%PY%" scripts\reset_stream.py || goto :erreur
"%PY%" scripts\stream_simulator.py --interval 0 || goto :erreur
"%PY%" src\streaming_ingest.py --available-now || goto :erreur

echo.
echo === 3/5 Pretraitement Spark SQL (silver / gold) ===
"%PY%" src\preprocessing.py || goto :erreur

echo.
echo === 4/5 Entrainement MLlib ===
"%PY%" src\train_model.py || goto :erreur

if /i "%~1"=="--pipeline-only" (
    echo.
    echo [run_all] Pipeline termine ^(--pipeline-only : API et interface non lancees^).
    goto :eof
)

echo.
echo === 5/5 Lancement de l'API et de l'interface ===
start "API Spark (FastAPI)" cmd /k ""%PY%" -m uvicorn api.main:app --port 8000"
echo Attente du demarrage de l'API (chargement de Spark et du modele)...
timeout /t 25 /nobreak > nul
start "Interface Streamlit" cmd /k ""%PY%" -m streamlit run app\streamlit_app.py --server.port 8501"
echo.
echo API        : http://localhost:8000/docs
echo Interface  : http://localhost:8501
goto :eof

:erreur
echo.
echo [run_all] Une etape a echoue. Lisez le message ci-dessus.
exit /b 1
