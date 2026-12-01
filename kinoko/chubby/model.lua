-- 3-node Alakir Raft + Chubby (Leases with Monotonic Fencing Tokens + Linearizable CAS-KV)
-- Verifies strict serializability / linearizability of CAS-KV reads & racing writes,
-- Raft election safety, WAL durability, and monotonic lease fencing under real faults.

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

action("kv_race", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local k = draw.pick(keys)
  return { method = "POST", path = "/action/kv_race?key=" .. k }
end)

action("kv_read", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local k = draw.pick(keys)
  local n = draw.int(0, 2)
  return { method = "POST", path = "/action/kv_read?key=" .. k .. "&node=" .. n }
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

local join_roles = { "voter", "worker" }

action("node_join", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.has_leader == true and r.obs.n4_in_cluster == false end,
}, function(draw)
  local role = draw.pick(join_roles)
  return { method = "POST", path = "/action/node_join?role=" .. role }
end)

action("node_remove", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.has_leader == true and r.obs.n4_in_cluster == true end,
}, function(draw)
  return { method = "POST", path = "/action/node_remove" }
end)

-- Safety & Linearizability / Strict Serializability invariants (EVERY tick!)
always("at most one leader per Raft term", function(r)
  return r.obs.election_violation == 0
end)

always("removed node IDs are never reused across dynamic join/remove cycles", function(r)
  return r.obs.node_id_reuse_violation == 0
end)

always("KV history is strictly serializable (linearizable)", function(r)
  return r.obs.linearizability_violation == 0
end)

always("concurrent racing CAS on same version accepts at most one writer", function(r)
  return r.obs.race_double_accept == 0
end)

always("no two distinct values ever occupy the same KV version", function(r)
  return r.obs.divergent_version == 0
end)

always("reads never observe un-invoked or corrupted KV values", function(r)
  return r.obs.phantom_value == 0
end)

always("no acknowledged CAS-KV write is lost", function(r)
  return r.obs.kv_lost == 0
end)

always("committed KV value prefix always matches its version", function(r)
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
local function clean_status(asked, answer)
  if answer == nil or answer.err ~= nil then return true end
  local s = answer.result.status
  return s == 200 or s == 409 or s == 503 or s == 504
end

reply("kv_cas", "kv_cas returns clean status", clean_status)
reply("kv_race", "kv_race returns clean status", clean_status)
reply("kv_read", "kv_read returns clean status", clean_status)
reply("lease_acquire", "lease_acquire returns clean status", clean_status)
reply("lease_manage", "lease_manage returns clean status", clean_status)
reply("node_join", "node_join returns clean status", clean_status)
reply("node_remove", "node_remove returns clean status", clean_status)

-- Liveness / convergence invariants (after faults heal!)
eventually("cluster elects a leader after faults heal", function(r)
  return r.obs.has_leader == true and r.obs.leader_ready == true
end)

eventually("all active cluster nodes converge to identical KV and lease state", function(r)
  return r.obs.converged == true
end)

-- Reachability compass checks
sometimes("multiple CAS-KV increments committed", function(r)
  return r.obs.kv_acked_total >= 4
end)

sometimes("multiple KV reads and concurrent CAS races exercised", function(r)
  return r.obs.kv_reads_total >= 3 and r.obs.kv_races_total >= 2
end)

sometimes("lease acquired with advancing fencing tokens", function(r)
  return r.obs.max_fence_token >= 3
end)

sometimes("leader election advanced past term 1", function(r)
  return r.obs.max_term >= 2
end)

sometimes("dynamically joined a new node into the live cluster under faults", function(r)
  return r.obs.node_joins_ok >= 1
end)

sometimes("dynamically removed a node from the live cluster and preserved quorum", function(r)
  return r.obs.node_removes_ok >= 1
end)

-- Real fault injection: crashes (WAL reboot), freezes (lease expiry), partitions, latency
fault { down = "n1" }
fault { down = "n2" }
fault { down = "n3" }
fault { down = "n4" }
fault { pause = "n1" }
fault { pause = "n2" }
fault { pause = "n3" }
fault { pause = "n4" }
fault { cut = { "n1", "n2" } }
fault { cut = { "n2", "n3" } }
fault { cut = { "n1", "n3" } }
fault { cut = { "n1", "n4" } }
fault { slow = "n1", ms = 150 }
fault { slow = "n2", ms = 150 }
