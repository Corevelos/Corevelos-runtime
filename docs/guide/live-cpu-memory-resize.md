# Live CPU & Memory Resize

Scale up the CPU and/or memory of an **already running** sandbox in place,
without pausing it, rebuilding its template, or losing running processes,
open files, and network connections.

This is different from [Dynamic CPU, Memory & Rootfs
Resize](./dynamic-cpu-memory-resize.md), which applies overrides **when a
sandbox is created**. Live resize changes a sandbox that is already up.

## API

`POST /sandboxes/{sandboxID}/resize` on CubeAPI, on the same lifecycle timeout
budget as pause/resume.

Request fields (at least one dimension is required):

| Field | Unit | Notes |
| --- | --- | --- |
| `cpu` | millicores | Must be a whole-vCPU multiple of `1000` when increasing. |
| `cpuCount` | vCPUs | E2B-style alias; `4` means `cpu: 4000`. |
| `memory` | MiB | Must grow in `128 MiB` steps. |
| `memoryMB` | MiB | Alias for `memory`. |

Conflicting aliases and explicit `0` values are rejected with `400`.
Omitted dimensions keep their current value. Targets must be greater than or
equal to the current value; shrinking is not supported.

```bash
curl -X POST "http://<cubeapi-host>:3000/sandboxes/<sandbox-id>/resize" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: <api-key>" \
  -d '{"cpuCount": 4, "memoryMB": 2048}'
```

Response `200`:

```json
{"sandboxID": "<sandbox-id>", "cpuCount": 4, "memoryMB": 2048}
```

A request equal to the current resources is an idempotent no-op (`200`).
Retrying the same request after a transient failure is safe.

## Limits and validation

- **Scale-up only** — CPU and memory can only grow.
- **Template ceilings** — targets are validated against `maxCpu` /
  `maxMemory` declared on the template at build time. Without a declared
  ceiling, that dimension cannot grow (only an equal-target no-op is allowed).
- **Granularity** — CPU increases are whole vCPUs (`1000` millicores); memory
  growth is a multiple of `128 MiB` (ACPI DIMM alignment). The ACPI memory
  hotplug slot limit of the snapshot lineage still applies and may reject a
  resize with a clear error.
- **Host architecture** — `x86_64` only; ARM64 hosts reject the request.
- **Single-container sandboxes** — a sandbox with multiple containers cannot be
  live resized.
- **Running sandbox only** — paused, pausing, or busy sandboxes (snapshot,
  rollback, commit in progress) return `409`.

## Error responses

| Status | Meaning |
| --- | --- |
| `400` | Invalid target, non-whole vCPU, unaligned memory, or above ceiling. |
| `404` | Sandbox not found. |
| `409` | Sandbox paused or busy, the node has insufficient capacity, or the sandbox's shim does not declare `ext.resize_vm`. |
| `503` | A control-plane dependency (for example the lock store) is temporarily unavailable; retry. |
| `500` | Unexpected backend error, including an unreachable compute node. |

## How it works

The control plane validates the target against the sandbox's persisted spec
and template ceilings, holds the sandbox lifecycle lock, and sends the target
to the compute node. The node:

1. reserves the incremental CPU/memory demand against node quota;
2. raises the sandbox's host cgroup limit;
3. asks CubeShim to hotplug the new vCPUs/memory into the running VM and
   online them in the guest;
4. raises the guest container's cgroup limits;
5. commits the resized spec to the node metadata and the control plane.

The order is deliberate: the host limit is raised before the VMM allocates
memory so a host OOM killer cannot target the live VM. If the VMM or guest
rejects the resize before allocating, the host limit is restored. If the
allocation may have happened, the raised limit is kept and the metadata is left
unchanged so a retry can finish the operation safely.

The resized specification is preserved across pause/resume, restart, snapshot,
commit, and clone. The **running** sandbox's writable root filesystem is not
expanded by this endpoint (see the create-time `rootfsSize` feature).

## Compatibility and rollout

CubeShim declares the new capability `ext.resize_vm` in its artifact
`capabilities.json`. Cubelet refuses a live resize against an older shim that
does not declare it, so mixed-version clusters fail closed with a clear error.

Roll out compute-node components first (CubeShim, then Cubelet), then
CubeMaster and CubeAPI. Cubelet and CubeShim are backwards compatible with the
existing Update actions and hotplug features.

Publish a new CubeShim release under a new version directory; never mutate a
version directory that running sandboxes were started from, because Cubelet
resolves a sandbox's capabilities from the artifact path bound to it. Templates
bind the CubeShim version recorded on their ready replica, so rebuild or
recommit templates (or migrate their shim binding) after the node rollout
before relying on live resize for newly created sandboxes. Sandboxes still
bound to an old shim version keep that version and return `409` with a clear
missing-capability message until they are recreated on a capable shim.
