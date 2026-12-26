package.path = "./lua/?.lua;" .. package.path

-- path_rewrite_phase.lua is a top-level phase script, so every case re-runs
-- it via dofile against a freshly mocked ngx.

local resolved, upstream_uri

package.loaded["utils"] = {
    respond_bad_request = function()
        error({ status = 400 }, 0)
    end,
    respond_forbidden = function()
        error({ status = 403 }, 0)
    end,
}
package.loaded["sandbox_backend"] = {
    resolve_backend = function(ins_id, container_port)
        resolved[#resolved + 1] = { ins_id = ins_id, container_port = container_port }
        return "192.168.0.10", "30000", nil
    end,
}
package.loaded["request_host"] = {
    apply = function(_mask, _container_port) end,
}

local function run(uri, http_host)
    resolved, upstream_uri = {}, nil
    ngx = {
        ERR = "ERR",
        var = { uri = uri, http_host = http_host, http_x_cube_request_id = "test-request" },
        log = function() end,
        req = {
            set_uri = function(u, _jump)
                upstream_uri = u
            end,
        },
    }
    return pcall(dofile, "lua/path_rewrite_phase.lua")
end

local ok, err = run("/sandbox/7c8fbcd/49983/files?path=/tmp")
assert(ok, "routed request raised: " .. tostring(err))
assert(upstream_uri == "/files?path=/tmp", "unexpected upstream uri: " .. tostring(upstream_uri))
assert(#resolved == 1 and resolved[1].ins_id == "7c8fbcd" and resolved[1].container_port == "49983",
    "backend must be resolved for the parsed sandbox and port")
assert(ngx.var.backend_ip == "192.168.0.10" and ngx.var.backend_port == "30000")

ok, err = run("/sandbox/evil.id/49983/")
assert(not ok and type(err) == "table" and err.status == 400, "malformed path must return 400")
assert(#resolved == 0 and upstream_uri == nil, "malformed path must not rewrite or resolve")

-- Plain path-mode hosts without a <port>-<sandbox-id> host target still work.
ok, err = run("/sandbox/7c8fbcd/49983/files?path=/tmp", "10.0.0.5:8081")
assert(ok, "plain path-mode host must route: " .. tostring(err))
assert(upstream_uri == "/files?path=/tmp", "unexpected path-mode upstream uri: " .. tostring(upstream_uri))
assert(#resolved == 1 and resolved[1].ins_id == "7c8fbcd" and resolved[1].container_port == "49983")

-- A host-style sandbox target (preview proxy / SDK host URL) must never be
-- overridden by /sandbox/... path routing to another port or sandbox.
for _, host in ipairs({ "3000-a.cube.app", "3000-a.cube.app:8081", "3000-a.cube.app." }) do
    for _, path in ipairs({ "/sandbox/a/49983/process.Process/Start", "/sandbox/b/3000/capture" }) do
        ok, err = run(path, host)
        assert(not ok and type(err) == "table" and err.status == 403,
            "host-mode request must reject path routing (" .. host .. path .. "): " .. tostring(err))
        assert(#resolved == 0 and upstream_uri == nil,
            "host-mode path routing must not resolve or rewrite")
    end
end

print("path_rewrite_phase route tests passed")
