@echo off
setlocal enabledelayedexpansion

rem ---------------------------------------------------------------------------
rem create_folders.bat
rem Creates the folder structure AND the empty placeholder files for the
rem Airflow Schedule Conversion POC.
rem
rem Safe to re-run: existing folders and files are left untouched, so real
rem content is never overwritten. Run it from anywhere; the tree is created
rem next to this script.
rem ---------------------------------------------------------------------------

set "ROOT=%~dp0"
if "%ROOT:~-1%"=="\" set "ROOT=%ROOT:~0,-1%"

echo Creating POC structure under:
echo   %ROOT%
echo.

rem ---------------------------------------------------------------------------
rem 1. Folders
rem ---------------------------------------------------------------------------
echo [folders]
for %%D in (
  "config"
  "src"
  "tests"
  "tests\fixtures"
  "input_dags"
  "output"
  "output\proposed"
  "output\diffs"
  "output\validation"
  "output\staging"
  "output\verify"
  "examples"
  "examples\custom_timetables"
) do (
  if not exist "%ROOT%\%%~D" (
    mkdir "%ROOT%\%%~D"
    if errorlevel 1 (echo   FAILED   %%~D) else (echo   created  %%~D)
  ) else (
    echo   exists   %%~D
  )
)

echo.
echo [files]
rem ---------------------------------------------------------------------------
rem 2. Empty placeholder files (name + extension in its folder)
rem ---------------------------------------------------------------------------
for %%F in (
  "README.md"
  "config\timetable_rules.json"
  "src\__init__.py"
  "src\discovery.py"
  "src\parser.py"
  "src\extractor.py"
  "src\classifier.py"
  "src\cron_engine.py"
  "src\transformer.py"
  "src\validator.py"
  "src\reporter.py"
  "src\main.py"
  "tests\test_parser.py"
  "tests\test_classifier.py"
  "tests\test_cron_engine.py"
  "tests\test_transformer.py"
  "tests\test_validator.py"
  "tests\fixtures\daily_timetable_fixture_v1.json"
  "tests\fixtures\next_day_daily_fixture_v1.json"
  "tests\fixtures\monthly_timetable_fixture_v1.json"
  "input_dags\dag_daily_sales.py"
  "input_dags\dag_next_day_daily_reports.py"
  "input_dags\dag_next_day_cutoff_only.py"
  "input_dags\dag_monthly_billing.py"
  "input_dags\dag_next_day_monthly.py"
  "input_dags\dag_already_cron.py"
  "input_dags\dag_unknown_timetable.py"
  "input_dags\dag_dynamic_schedule.py"
  "input_dags\dag_conflicting_fields.py"
  "input_dags\dag_taskflow_monthly.py"
  "input_dags\dag_parse_error.py"
  "examples\custom_timetables\__init__.py"
  "examples\custom_timetables\daily.py"
  "examples\custom_timetables\monthly.py"
) do (
  if not exist "%ROOT%\%%~F" (
    type nul > "%ROOT%\%%~F"
    if errorlevel 1 (echo   FAILED   %%~F) else (echo   created  %%~F)
  ) else (
    echo   exists   %%~F
  )
)

echo.
echo Done.
endlocal
