#Requires -Version 7.4
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $true
$ProgressPreference = 'SilentlyContinue'

$url = 'https://releases.astral.sh/github/python-build-standalone/releases/download/20261215/cpython-3.13.18%2B20261215-x86_64-pc-windows-msvc-install_only_stripped.tar.gz'
$sha256 = '8eeb270d51cc9cd544cb6c314719f170b251859b61016ec7915494d016ef5932'

$temp = [IO.Directory]::CreateTempSubdirectory('bridge-').FullName
Push-Location -LiteralPath (Split-Path $PSScriptRoot)
try {
    $archive = "$temp/python.tar.gz"
    curl.exe --fail --silent --show-error --location --retry 2 --max-time 180 --output $archive $url
    if ((Get-FileHash -LiteralPath $archive).Hash -ne $sha256) {
        throw 'Python runtime SHA256 mismatch'
    }
    tar.exe -xf $archive -C $temp --exclude python/Lib/ensurepip --exclude python/Lib/site-packages `
        --exclude __pycache__
    $python = "$temp/python/python.exe"
    $site = "$temp/python/Lib/site-packages"
    # Isolate both the launcher and direct service invocations. Process pywin32.pth.
    @('Lib', 'DLLs', '.', 'Lib\site-packages', 'import site') |
        Set-Content -LiteralPath "$temp/python/python313._pth" -Encoding ascii
    $version = & $python -B -c 'import tomllib; print(tomllib.load(open("pyproject.toml","rb"))["project"]["version"])'
    $name = "bridge-$version-windows-x86_64"

    uv export --locked --no-default-groups --extra ctp --extra sopt --extra qmt --no-emit-project `
        --output-file "$temp/requirements.txt" --quiet
    # Build the CTP and SOPT extensions with a development interpreter matching the portable ABI.
    uv pip install --python 3.13 --target $site --link-mode copy --no-deps --strict `
        -r "$temp/requirements.txt"

    # Verify the packaged native modules without reading the user's vn.py settings.
    Push-Location -LiteralPath $temp
    try {
        New-Item -ItemType Directory -Path '.vntrader' | Out-Null
        & $python -B -c 'from vnpy_ctp import CtpGateway; from vnpy_ctp.api import MdApi, TdApi'
        & $python -B -c 'from vnpy_sopt import SoptGateway; from vnpy_sopt.api import MdApi, TdApi'
    } finally {
        Pop-Location
    }

    # Omit generated entry points bound to the staging interpreter.
    & $python -B -c @'
from pathlib import Path
import shutil
import sys

lib = Path(sys.prefix, "Lib")
site = lib / "site-packages"
shutil.rmtree(site / "bin")
for record in site.glob("*.dist-info/RECORD"):
    lines = record.read_bytes().splitlines(keepends=True)
    if any(line.startswith(b"bin/") for line in lines):
        record.write_bytes(b"".join(line for line in lines if not line.startswith(b"bin/")))
for cache in list(lib.rglob("__pycache__")):
    shutil.rmtree(cache)
'@
    New-Item -ItemType Directory -Path "$site/bridge" | Out-Null
    Copy-Item src/bridge/*.py "$site/bridge"

    $root = New-Item -ItemType Directory -Path "$temp/$name"
    Move-Item -LiteralPath "$temp/python" -Destination $root.FullName
    Copy-Item config.example.toml, LICENSE $root.FullName
    @('@echo off', '"%~dp0python\python.exe" -B -m bridge.cli %*', 'exit /b %errorlevel%') |
        Set-Content -LiteralPath "$root/bridge.cmd" -Encoding ascii

    $dist = New-Item -ItemType Directory -Path dist -Force
    $zip = "$name.zip"
    [IO.Compression.ZipFile]::CreateFromDirectory($root.FullName, "$temp/$zip", 'Optimal', $true)
    $hash = (Get-FileHash -LiteralPath "$temp/$zip").Hash.ToLowerInvariant()
    "$hash  $zip" | Set-Content -LiteralPath "$temp/$zip.sha256" -Encoding ascii
    Move-Item -LiteralPath "$temp/$zip", "$temp/$zip.sha256" -Destination $dist.FullName -Force
    Write-Host "$hash  dist/$zip"
} finally {
    Pop-Location
    Remove-Item -LiteralPath $temp -Recurse -Force
}
