<div align="center">

<h1>Corevelos Runtime</h1>

<p>
  <strong>Hardware-Isolated VMs Runtime for Multi-Tenant AI Agents &amp; Cloud PaaS</strong>
</p>

<p>
  Built on <a href="https://github.com/TencentCloud/CubeSandbox"><strong>TencentCloud/CubeSandbox</strong></a> · Maintained by <a href="https://github.com/Corevelos"><strong>Corevelos</strong></a>
</p>

<p>
  <a href="https://github.com/Corevelos/Corevelos-runtime/stargazers">
    <img src="https://img.shields.io/github/stars/Corevelos/Corevelos-runtime?style=social" alt="Star Corevelos-runtime on GitHub" />
  </a>
  <a href="https://github.com/Corevelos/Corevelos-runtime/issues">
    <img src="https://img.shields.io/github/issues/Corevelos/Corevelos-runtime" alt="GitHub Issues" />
  </a>
  <a href="./LICENSE">
    <img src="https://img.shields.io/badge/License-Apache_2.0-2ea44f" alt="Apache 2.0 License" />
  </a>
  <a href="https://github.com/TencentCloud/CubeSandbox">
    <img src="https://img.shields.io/badge/Upstream-CubeSandbox-0969da" alt="Based on TencentCloud/CubeSandbox" />
  </a>
  <a href="./CONTRIBUTING.md">
    <img src="https://img.shields.io/badge/PRs-Welcome-brightgreen" alt="PRs Welcome" />
  </a>
</p>

<p>
  <a href="#why-this-fork-exists"><strong>Why This Fork Exists</strong></a> ·
  <a href="#architecture"><strong>Architecture</strong></a> ·
  <a href="#getting-started"><strong>Getting Started</strong></a> ·
  <a href="#corevelos-ecosystem"><strong>Ecosystem</strong></a> ·
  <a href="./docs/index.md"><strong>Docs</strong></a>
</p>

</div>

> ⭐ **[Star this repo](https://github.com/Corevelos/Corevelos-runtime/stargazers) to show your support**—and help shape the project by [reporting issues](https://github.com/Corevelos/Corevelos-runtime/issues), opening PRs, or [contributing](./CONTRIBUTING.md).

---

## Overview

**Corevelos Runtime** (`Corevelos/Corevelos-runtime`) is Corevelos's open-source runtime fork of [**TencentCloud/CubeSandbox**](https://github.com/TencentCloud/CubeSandbox).

Under the hood, it inherits CubeSandbox's RustVMM/KVM MicroVM engine—combining dedicated per-sandbox OS kernels, eBPF network isolation, L7 egress policy enforcement, Copy-on-Write (`CubeCoW`) snapshots/clones, persistent volumes, and E2B-compatible APIs—and serves as the execution foundation for the Corevelos platform.

---

## Why This Fork Exists

Upstream CubeSandbox is a fast, capable MicroVM engine, while running a production **multi-tenant SaaS/PaaS** on top of it requires tighter platform guarantees, runtime visibility, and operational fixes. We maintain `Corevelos-runtime` openly so everyone can inspect, use, and benefit from:

- **Production Patches & Hardening:** Targeted reliability, security, and operational fixes tailored for real multi-tenant production workloads.
- **Multi-Tenant Metering & Telemetry (Corevelos Standards):** Extending the runtime beyond node-local scrapes toward authoritative, tenant-attributed **vCPU, RAM, network, and physical storage metering** (ephemeral rootfs, pause images, snapshots, volumes, and templates).
- **Open-Standard Event & Usage APIs:** Designing runtime usage and lifecycle event interfaces around open standards (such as CloudEvents-style event streams) so external control planes and open-source metering stacks can consume accurate state transitions cleanly.
- **Strict Runtime Controls:** Quota hooks, hard runtime limits, and predictable pause/stop behavior needed to operate safely across untrusted multi-tenant workloads.
- **Clean Upstream Compatibility:** Keeping `master` aligned with `TencentCloud/CubeSandbox` and isolating Corevelos additions on `main` so upstream security and feature releases remain cleanly mergeable.

---

## Core Capabilities

| Area | What the Runtime Provides |
|---|---|
| **Hardware Isolation** | Every sandbox runs in its own KVM MicroVM with a dedicated OS kernel (built on Cloud Hypervisor / Kata Containers) and eBPF isolation (`CubeVS`). |
| **Fast Boot & Density** | Snapshot/CoW cloning (`CubeCoW`), resource pooling, sub-100ms snapshots/rollbacks, and automatic pause/resume (`AutoPause`/`AutoResume`). |
| **Network & Egress Security** | Kernel-level eBPF traffic isolation paired with `CubeEgress` L7 domain filtering, access auditing, and credential injection so secrets stay outside the guest. |
| **Storage & Volumes** | Local XFS reflink CoW storage, shared `cubestor`/`jfs` CoW backends backed by S3-compatible object storage or JuiceFS (the old `s3` VM backend was removed in v0.9.1), the separate S3-compatible volume plugin, and filesystem-only snapshot modes. |
| **E2B-Compatible Surface** | Compatible REST and proxy layers (`CubeAPI` & `CubeProxy`), drop-in SDK adapters, and Kubernetes/bare-metal/PVM deployment tooling. |

> [!NOTE]
> **Development Focus on `main`:** Upstream runtime features above are inherited from CubeSandbox (`v0.8+` on `master`). Real-time multi-tenant metering APIs, measured storage reporting, and CloudEvents lifecycle streams are actively engineered on `main`. Watch releases or **star the repository** to follow updates as they land.

---

## Architecture

<p align="center">
  <img src="./docs/assets/cube-sandbox-arch.png" alt="Runtime Architecture Diagram" width="760" />
</p>

| Component | Language / Layer | Responsibility |
|---|---|---|
| **`CubeAPI`** | Rust | E2B-compatible REST API gateway handling sandbox, snapshot, template, and volume requests. |
| **`CubeMaster`** | Go | Cluster orchestrator managing scheduling, cluster state, and dispatch to compute nodes. |
| **`Cubelet`** | Go | Per-node agent managing local MicroVM lifecycles, cgroup resource metrics, and node storage. |
| **`CubeProxy`** | OpenResty / Lua | Reverse proxy routing client/guest traffic cleanly to active sandbox instances. |
| **`CubeVS`** | Go / eBPF | Kernel-level virtual switch enforcing inter-sandbox isolation and network policy. |
| **`CubeEgress`** | OpenResty / Lua | L7 egress gateway for domain allow/deny rules, audit logging, and credential injection. |
| **`CubeHypervisor` & `CubeShim`** | Rust | Virtualization VMM (Cloud Hypervisor derivative) and containerd Shim v2 runtime integration. |
| **`CubeOps` & `CubeObservability`** | Go / Grafana | Node operations tooling and Prometheus/Grafana/Loki observability integration. |

For architectural deep dives, read [Architecture Overview](./docs/architecture/overview.md) and [CubeVS Network Model](./docs/architecture/network.md).

---

## Getting Started

The underlying runtime targets **Linux with KVM support** (`x86_64` or `ARM64`). Choose the deployment guide that fits your environment:

- **[Quick Start Guide](./docs/guide/quickstart.md)** — End-to-end cluster setup, template creation, and running your first sandbox.
- **[PVM / Cloud VM Deployment](./docs/guide/pvm-deploy.md)** — Run on cloud VMs without requiring bare-metal nested virtualization.
- **[Bare-Metal Deployment](./docs/guide/bare-metal-deploy.md)** — Production setup directly on bare-metal KVM hosts.
- **[Development VM Environment](./docs/guide/dev-environment.md)** — Try the stack inside a local QEMU VM when KVM hardware is unavailable.
- **[Full Documentation Index](./docs/index.md)** — Complete architecture, storage, observability, and operator guides.

---

## Corevelos Ecosystem

Explore the rest of the Corevelos open-source platform and client ecosystem:

- [**`Corevelos/Corevelos`**](https://github.com/Corevelos/Corevelos) — Control plane & web console (Fastify 5 REST API, React 19 UI, `/mcp`, App Hosting, Managed PostgreSQL 17, Docker Compose self-hosting)
- [**`corevelos-sdk-typescript`**](https://github.com/Corevelos/corevelos-sdk-typescript) — TypeScript / Node.js SDK
- [**`corevelos-sdk-python`**](https://github.com/Corevelos/corevelos-sdk-python) — Python SDK
- [**`corevelos-cli`**](https://github.com/Corevelos/corevelos-cli) — Command-line client
- [**`corevelos-mcp`**](https://github.com/Corevelos/corevelos-mcp) — Model Context Protocol (MCP) server
- [**`skills`**](https://github.com/Corevelos/skills) — Official portable Agent Skills (`agentskills.io`)

---

## Branch Layout & Upstream Sync Model

To keep rebases and upstream merges predictable:

- **`master`** mirrors `TencentCloud/CubeSandbox` cleanly without Corevelos modifications.
- **`main`** *(default branch)* holds Corevelos patches, metering extensions, and platform hardening in isolated modules wherever possible.

---

## Contributing & Support

Contributions, bug reports, security feedback, and architectural discussions are welcome:

- Open an issue or feature suggestion in [**GitHub Issues**](https://github.com/Corevelos/Corevelos-runtime/issues).
- Check [CONTRIBUTING.md](./CONTRIBUTING.md) before submitting a pull request.

---

## License & Acknowledgments

**Corevelos Runtime** is open source under the [**Apache License 2.0**](./LICENSE).
All upstream copyright notices, derivation details, and third-party attributions (`TencentCloud/CubeSandbox`, `kata-containers`, `cloud-hypervisor`, and `cilium/bpf` under `BSD-2-Clause`) are preserved in [**NOTICE**](./NOTICE).

We gratefully acknowledge [**TencentCloud/CubeSandbox**](https://github.com/TencentCloud/CubeSandbox), [**Cloud Hypervisor**](https://github.com/cloud-hypervisor/cloud-hypervisor), [**Kata Containers**](https://github.com/kata-containers/kata-containers), `virtiofsd`, `containerd-shim-rs`, `ttrpc-rust`, and `cilium/bpf` whose open-source engineering made this runtime possible.
