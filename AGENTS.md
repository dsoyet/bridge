## Related Repositories

- vnpy_binance: https://github.com/dsoyet/vnpy_binance
  - Binance gateway implementation and exchange API integration.
- vnpy_ib: https://github.com/dsoyet/vnpy_ib
  - Interactive Brokers gateway implementation.
- vnpy_ctp: https://github.com/dsoyet/vnpy_ctp
  - CTP gateway implementation.
- vnpy_sopt: https://github.com/dsoyet/vnpy_sopt
  - CTP securities options gateway implementation.
- bestmcp: https://github.com/dsoyet/bestmcp
  - Read-only trading RPC consumer and analysis tools.
- bestnix: https://github.com/dsoyet/bestnix
  - Nix packaging and Linux service deployment.
- scoop-dev: https://github.com/dsoyet/dev
  - Scoop manifests and Windows application distribution.

When a task requires changes to related repositories:

- Fetch their current source on demand using Git or GitHub CLI.
- Follow each repository's own AGENTS.md and SPEC.md.
- Use temporary working directories when a local checkout is unnecessary.
- Keep changes independently committed in their respective repositories.
- Verify cross-repository compatibility before publishing.
