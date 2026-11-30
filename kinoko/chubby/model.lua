-- 3-node Alakir Raft + Chubby (Leases with Monotonic Fencing Tokens + Linearizable CAS-KV)
-- Verifies Raft election safety, CAS-KV durability & linearizability, and lease fencing
-- under real container crashes (down), VM freezes (pause), partitions (cut), and latency (slow).

config {
  ready_deadline_s = 120,
  observe_ms = 50,
  settle_s = 10,
  max_fault_s = 6,
}

setup("driver ready", "client", "until python3 -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:9000/health', timeout=1)\" 2>/dev/null; do sleep 0.2; done")
setup("3-node cluster ready", "client", "until python3 -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:9000/ready', timeout=2)\" 2>/dev/null; do sleep 0.3; done")

resource("obs", {
  http = { "client", "127.0.0.1", 9000 },
  path = "/observe",
  read = function(res)
    if res.status == 200 and res.json ~= nil then
      return res.json
    end
  end,
})

resource("phase", {
  http = { "client", "127.0.0.1", 9000 },
  path = "/observe",
  read = function(res)
    if res.status == 200 and res.json ~= nil then
      return res.json.phase
    end
  end,
  steer = true,
})

local keys = { "k1", "k2", "k3" }
local kv_modes = { "inc", "inc", "inc", "stale" }

action("kv_cas", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local k = draw.pick(keys)
  local mode = draw.pick(kv_modes)
  return { method = "POST", path = "/action/kv_cas?key=" .. k .. "&mode=" .. mode }
end)

local lease_names = { "pg/primary", "worker/billing" }
local holders = { "h1", "h2", "h3" }

action("lease_acquire", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local name = draw.pick(lease_names)
  local holder = draw.pick(holders)
  return { method = "POST", path = "/action/lease?name=" .. name .. "&holder=" .. holder .. "&op=acquire" }
end)

local active_ops = { "renew", "release", "stale_renew" }

action("lease_manage", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.max_fence_token >= 1 end,
}, function(draw)
  local name = draw.pick(lease_names)
  local op = draw.pick(active_ops)
  return { method = "POST", path = "/action/lease?name=" .. name .. "&holder=h1&op=" .. op }
end)

-- Safety invariants (must hold on EVERY tick!)
always("at most one leader per Raft term", function(r)
  return r.obs.election_violation == 0
end)

always("no acknowledged CAS-KV write is lost", function(r)
  return r.obs.kv_lost == 0
end)

always("committed KV value always matches its version", function(r)
  return r.obs.kv_mismatch == 0
end)

always("stale CAS version is never accepted", function(r)
  return r.obs.stale_cas_accepted == 0
end)

always("lease fencing tokens are strictly monotonic", function(r)
  return r.obs.fence_regression == 0
end)

always("stale or released lease token cannot be renewed", function(r)
  return r.obs.stale_renew_accepted == 0
end)

-- Reply contracts
reply("kv_cas", "kv_cas returns clean status", function(asked, answer)
  if answer == nil or answer.err ~= nil then return true end
  local s = answer.result.status
  return s == 200 or s == 409 or s == 503 or s == 504
end)

reply("lease_acquire", "lease_acquire returns clean status", function(asked, answer)
  if answer == nil or answer.err ~= nil then return true end
  local s = answer.result.status
  return s == 200 or s == 409 or s == 503 or s == 504
end)

reply("lease_manage", "lease_manage returns clean status", function(asked, answer)
  if answer == nil or answer.err ~= nil then return true end
  local s = answer.result.status
  return s == 200 or s == 409 or s == 503 or s == 504
end)

-- Liveness / convergence invariants (after faults heal!)
eventually("cluster elects a leader after faults heal", function(r)
  return r.obs.has_leader == true
end)

eventually("all three nodes converge to identical KV and lease state", function(r)
  return r.obs.converged == true
end)

-- Reachability compass checks
sometimes("multiple CAS-KV increments committed", function(r)
  return r.obs.kv_acked_total >= 4
end)

sometimes("lease acquired with advancing fencing tokens", function(r)
  return r.obs.max_fence_token >= 3
end)

sometimes("leader election advanced past term 1", function(r)
  return r.obs.max_term >= 2
end)

-- Real fault injection: crashes (WAL reboot), freezes (lease expiry), partitions, latency
fault { down = "n1" }
fault { down = "n2" }
fault { down = "n3" }
fault { pause = "n1" }
fault { pause = "n2" }
fault { pause = "n3" }
fault { cut = { "n1", "n2" } }
fault { cut = { "n2", "n3" } }
fault { cut = { "n1", "n3" } }
fault { slow = "n1", ms = 150 }
fault { slow = "n2", ms = 150 }
