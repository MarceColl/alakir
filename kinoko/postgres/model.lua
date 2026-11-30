-- 3-node Alakir Managed Postgres (real PostgreSQL 15 + Chubby Leases + ANY 1 Sync Replication)
-- Verifies zero split-brain primaries, RPO=0 under synchronous failover, strict serializability
-- of SQL CAS + direct reads, single-primary VIP routing, and automatic pg_rewind rejoin.

config {
  ready_deadline_s = 180,
  observe_ms = 150,
  settle_s = 20,
  max_fault_s = 7,
}

setup("driver ready", "client", "until python3 -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:9000/health', timeout=1)\" 2>/dev/null; do sleep 0.2; done")
setup("3-node sync Postgres cluster ready", "client", "until python3 -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:9000/ready', timeout=5)\" 2>/dev/null; do sleep 0.5; done")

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

local cas_keys = { "k1", "k2" }

action("sql_write", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  return { method = "POST", path = "/action/sql_write" }
end)

action("sql_cas", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local k = draw.pick(cas_keys)
  return { method = "POST", path = "/action/sql_cas?key=" .. k }
end)

action("sql_read", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local k = draw.pick(cas_keys)
  local n = draw.int(0, 2)
  return { method = "POST", path = "/action/sql_read?key=" .. k .. "&node=" .. n }
end)

action("planned_failover", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.writable_primaries == 1 and r.obs.standbys_up >= 1 end,
}, function(draw)
  return { method = "POST", path = "/action/failover" }
end)

-- Safety, RPO=0 & Strict Serializability invariants (checked EVERY tick!)
always("at most one writable PostgreSQL primary at any instant", function(r)
  return r.obs.split_brain_primaries == 0
end)

always("RPO=0: zero acknowledged SQL commits ever lost", function(r)
  return r.obs.rpo_lost == 0
end)

always("pg-app.alakir VIP routes to at most one primary", function(r)
  return r.obs.vip_multi_backend == 0
end)

always("SQL CAS history is strictly serializable (linearizable)", function(r)
  return r.obs.linearizability_violation == 0
end)

always("no two distinct SQL values occupy the same CAS version", function(r)
  return r.obs.divergent_version == 0
end)

always("SQL reads never observe un-invoked values", function(r)
  return r.obs.phantom_value == 0
end)

always("primary lease fencing tokens are strictly monotonic", function(r)
  return r.obs.fence_regression == 0
end)

-- Reply contracts
local function clean_status(asked, answer)
  if answer == nil or answer.err ~= nil then return true end
  local s = answer.result.status
  return s == 200 or s == 409 or s == 503 or s == 504
end

reply("sql_write", "sql_write returns clean status", clean_status)
reply("sql_cas", "sql_cas returns clean status", clean_status)
reply("sql_read", "sql_read returns clean status", clean_status)
reply("planned_failover", "planned_failover returns clean status", clean_status)

-- Liveness & convergence after faults heal
eventually("cluster elects a writable Postgres primary after faults heal", function(r)
  return r.obs.has_leader == true and r.obs.writable_primaries == 1
end)

eventually("all 3 Postgres nodes converge with 100% of acknowledged commits", function(r)
  return r.obs.converged == true
end)

-- Reachability goals
sometimes("multiple ACID SQL commits persisted", function(r)
  return r.obs.acked_writes >= 4
end)

sometimes("SQL CAS and direct primary reads exercised", function(r)
  return r.obs.cas_acked >= 2 and r.obs.sql_reads >= 2
end)

sometimes("real Postgres failover advanced fence token", function(r)
  return r.obs.max_fence_token >= 2
end)

sometimes("former primary rewound and rejoined as hot standby", function(r)
  return r.obs.rejoined_standby == true
end)

-- Real container faults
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
