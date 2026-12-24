# Bridge portable for Windows x86_64

## Build

On Windows x64 use PowerShell 7.4+, Windows tar.exe and curl.exe, uv and Git.
Build in an x64 Visual Studio 2022 Developer PowerShell with MSVC v143,
a Windows SDK and CPython 3.13 x64 development headers. The locked
vnpy_ctp and vnpy_sopt Git revisions build their native extensions with Meson and Ninja.
uv installs the Python build requirements in isolation. The build needs
access to Astral, PyPI and the locked CFQuant, vnpy_ctp and vnpy_sopt Git revisions.
The portable runtime includes the CTP and SOPT DLLs and needs no compiler.

```powershell
pwsh -NoProfile -File .\scripts\build-windows.ps1
```

The script verifies the pinned Astral CPython 3.13.18 archive, reads the
version from pyproject.toml and exports the locked dependencies with only
the ctp, sopt and qmt extras. It installs copies into a fresh temporary directory,
adds the Bridge Python sources and writes both files under dist.

- `bridge-<version>-windows-x86_64.zip`
- `bridge-<version>-windows-x86_64.zip.sha256`

The checksum applies to that build. ZIP timestamps can vary across runs.
Use `Get-FileHash -Algorithm SHA256` on the ZIP and compare with the
first field of the checksum file before extracting.

## Run

Extract the entire directory. Keep bridge.cmd, config.example.toml,
LICENSE and python together. The interpreter loads Bridge and its
dependencies from python\Lib\site-packages. The relative search paths
in python313._pth also apply when starting python.exe directly.

From the extracted directory, check the read-only example configuration.

```powershell
.\bridge.cmd --help
.\bridge.cmd --config .\config.example.toml --json doctor
```

The launcher preserves the calling directory. The CLI looks for config.toml
there by default. Keep the actual configuration outside the installation.
For a foreground run with the example's mock gateway, copy the example to
a new file at the path below. The mock gateway can auto-connect with
`allow_connections = false`. Leave trading and all real gateways disabled.
Use Ctrl+C to stop.

```powershell
.\bridge.cmd --config "C:\BridgeData\config.toml" serve
```

A service wrapper can use the absolute path to the bundled python.exe
and the same arguments shown below. Configure graceful console shutdown
with Ctrl+C or Ctrl+Break and allow time for cleanup before upgrading.

```powershell
.\python\python.exe -B -m bridge.cli --config "C:\BridgeData\config.toml" serve
```

The default runtime directory is `%LOCALAPPDATA%\bridge\<server.name>`
for the running account. An explicit relative server.runtime resolves
against the config directory. Give the account write access to its data
directory. Keep logs, SQLite files and credentials out of the versioned
installation.

## Native dependencies

The archive includes the CTP and SOPT market data and trading DLLs, CFQuant's
Python client and its native dependencies, including pywin32 and Frida.
The QMT gateway still needs a separately configured local CFQuant Lite
center for live operation. Doctor checks plugin discovery only.

The runtime ships vcruntime140.dll and vcruntime140_1.dll. Windows supplies
the Universal CRT. The tested gateway imports did not load a system
msvcp140.dll or mfc140u.dll. Optional pywin32 MAPI and GUI modules reference
those DLLs and may require the Microsoft Visual C++ x64 Redistributable.
The package does not install system components.
