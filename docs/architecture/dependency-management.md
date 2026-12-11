# Dependencies, supply chain and upgrades

Pin Go and go.sum before first external dependency, initial verified upstream target [Centrifuge v0.40.1](https://github.com/centrifugal/centrifuge/releases/tag/v0.40.1), [tag go.mod](https://raw.githubusercontent.com/centrifugal/centrifuge/v0.40.1/go.mod) requires Go 1.26.0. Put public Centrifuge types only behind its adapter; never use internal packages or commercial features. Enable experimental knobs only by flag with compatibility benchmarks and rollback.

Pin AWS Go v2 service modules and independent GameLift server v5 release once code lands. Record version, license/SPDX, behavior, protocol compatibility, security scan and change links. Treat update PRs as review work, not automatic promotion. Project source license proposal must be confirmed by owner before grant/release; upstream MIT status is independent. SBOM, govulncheck, secret scanning and dependency review gates should be explicitly verified in foundation.
