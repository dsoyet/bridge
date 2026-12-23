# Call with the bestnix overlay on pkgs.
{ lib, python313Packages, writableTmpDirAsHomeHook, withIB ? false, withBinance ? false }:
let
  py = python313Packages;
in
py.buildPythonApplication {
  pname = "bridge";
  version = "0.2.0";
  pyproject = true;
  src = lib.fileset.toSource {
    root = ./.;
    fileset = lib.fileset.unions [
      ./pyproject.toml
      ./LICENSE
      (lib.fileset.fileFilter (f: f.hasExt "py") ./src)
      (lib.fileset.fileFilter (f: f.hasExt "py") ./tests)
    ];
  };

  build-system = [ py.hatchling ];
  dependencies = with py; [
    vnpy vnpy-rpcservice filelock tzlocal pyzmq
  ] ++ lib.optionals withIB [ vnpy-ib ibapi ]
    ++ lib.optionals withBinance [ vnpy-binance ];

  nativeBuildInputs = [ writableTmpDirAsHomeHook ];
  nativeCheckInputs = [ py.pytestCheckHook ];
  pythonImportsCheck = [
    "bridge" "bridge.cli" "bridge.rpc" "bridge.service"
  ] ++ lib.optionals withIB [ "vnpy_ib" "vnpy_ib.session" "ibapi" ]
    ++ lib.optionals withBinance [ "vnpy_binance.portfolio_gateway" "vnpy_binance.spot_gateway" "vnpy_binance.portfolio" "vnpy_binance.binance_income" "vnpy_binance.wallet" "bridge.portfolio" "vnpy_rest" "vnpy_websocket" ];

  meta.mainProgram = "bridge";
}
