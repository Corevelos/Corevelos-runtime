#!/usr/bin/env bash
# Corevelos pre-build CI verification suite (runs inside cubesandbox-builder).
# Verifies eBPF compilation & protected peers, Neon Postgres TLS, template
# startup optimizations, metering/enforcement plane, and CubeAPI bounded timeouts.
set -euo pipefail

PHASE="${1:-prebuild}"

if [[ "${PHASE}" == "prebuild" ]]; then
  echo "=== [1/7] CubeNet eBPF codegen & Corevelos protected-peer tests ==="
  cd /workspace/CubeNet/cubevs
  make gen
  go test -count=1 -v -run '^TestCorevelos' ./...

  echo "=== [2/7] CubeMaster Postgres TLS, template startup, metering & sandbox tests ==="
  cd /workspace/CubeMaster
  go test -short -count=1 -gcflags=all=-l -v ./pkg/base/db -run '^TestCorevelos'
  go test -short -count=1 -gcflags=all=-l -v ./pkg/templatecenter -run '^TestCorevelos'
  go test -short -count=1 -gcflags=all=-l ./pkg/metering ./pkg/service/sandbox ./pkg/sandboxspec ./pkg/service/httpservice/cube

  echo "=== [3/7] CubeTemplateCenter Postgres TLS tests ==="
  cd /workspace/CubeTemplateCenter
  go test -short -count=1 -v ./cmd/templatecenter/app -run '^TestCorevelos'

  echo "=== [4/7] Cubelet metering & resource metrics tests ==="
  cd /workspace/Cubelet
  go test -count=1 ./plugins/cube/internals/metering ./plugins/cube/internals/resourcemetrics

  echo "=== [5/7] cube-lifecycle-manager tests ==="
  cd /workspace/cube-lifecycle-manager
  go test -count=1 ./...

  echo "=== [6/7] pkgs/cubedb tests ==="
  cd /workspace/pkgs/cubedb
  go test -short -count=1 ./...

  echo "=== [7/7] CubeAPI bounded lifecycle/volume timeout tests ==="
  cd /workspace/CubeAPI
  cargo test --bin cube-api routes::tests::corevelos -- --nocapture

  echo "=== ALL PRE-BUILD COREVELOS CHECKS PASSED ==="
elif [[ "${PHASE}" == "postbuild" ]]; then
  echo "=== [postbuild] Cubelet controller heartbeat timeout & Cubestor/rootfs storage tests ==="
  cd /workspace/Cubelet
  go test -count=1 -v ./plugins/controller -run '^TestCorevelos'
  go test -count=1 ./storage -run 'TestHybridStore|TestCubestor|TestResize|TestLocalResume'
  echo "=== ALL POST-BUILD COREVELOS CHECKS PASSED ==="
else
  echo "Unknown phase: ${PHASE}" >&2
  exit 1
fi
