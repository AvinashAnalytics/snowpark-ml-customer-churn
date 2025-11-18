<#
Run commands using the repository Python virtualenv.

Usage:
  .\run_with_venv.ps1 -- -m 03_ml_model.evaluate_model
  .\run_with_venv.ps1 -- src\03_ml_model\evaluate_model.py --model-dir ..\models\...

This script prefers the environment variable `VENV_PYTHON` (or `SNOWPARK_PYTHON`) if set,
otherwise it falls back to the repository venv at `00_setup\snowpark_env_311\Scripts\python.exe`.
#>

param(
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]] $RemainingArgs
)

# Determine script / repo root
$scriptRoot = Split-Path -Parent $MyInvocation.MyCommand.Definition

# Allow override from env var (useful for CI or alternate venvs)
$pythonOverride = $env:VENV_PYTHON
if (-not $pythonOverride) { $pythonOverride = $env:SNOWPARK_PYTHON }

if ($pythonOverride) {
    $pythonExe = $pythonOverride
} else {
    # Default location relative to repo root
    $candidate = Join-Path $scriptRoot "00_setup\snowpark_env_311\Scripts\python.exe"
    if (Test-Path $candidate) {
        $pythonExe = $candidate
    } else {
        # Also try common alternatives
        $alt = Join-Path $scriptRoot "00_setup\venv\Scripts\python.exe"
        if (Test-Path $alt) { $pythonExe = $alt }
        else { $pythonExe = $candidate }
    }
}

if (-not (Test-Path $pythonExe)) {
    Write-Error "Python executable not found at '$pythonExe'.\nSet the `VENV_PYTHON` environment variable to point to your python.exe, or ensure the repo venv exists at 00_setup\\snowpark_env_311."
    exit 1
}

# Execute the Python interpreter with remaining args
& $pythonExe @RemainingArgs

# Propagate exit code
exit $LASTEXITCODE
