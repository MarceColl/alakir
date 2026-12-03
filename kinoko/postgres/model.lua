-- 3-node Alakir Mini-Neon Postgres (Multi-Raft Safekeeper + S3 LSM PageServer
-- + Stateless `pgwire` v3 Compute + O(1) CoW Branching + Compaction/GC + Scale-to-Zero)

config {
  ready_deadline_s = 120,
  observe_ms = 150,
  settle_s = 12,
  max_fault_s = 5,
}

setup("driver ready", "client", "until python3 -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:9000/health', timeout=1)\" 2>/dev/null; do sleep 0.2; done")
setup("3-node Mini-Neon cluster + S3 ready", "client", "until python3 -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:9000/ready', timeout=5)\" 2>/dev/null; do sleep 0.3; done")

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

action("branch_and_write", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.acked_writes >= 1 and r.obs.branches < 3 end,
}, function(draw)
  return { method = "POST", path = "/action/branch" }
end)

action("compact_and_gc", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.acked_writes >= 2 end,
}, function(draw)
  return { method = "POST", path = "/action/compact_gc" }
end)

action("suspend_and_wake", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.has_leader == true and r.obs.acked_writes >= 1 end,
}, function(draw)
  return { method = "POST", path = "/action/suspend_wake" }
end)

action("wipe_compute", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  return { method = "POST", path = "/action/wipe_compute" }
end)

action("zombie_write", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.max_fence_token >= 2 end,
}, function(draw)
  return { method = "POST", path = "/action/zombie_write" }
end)

-- Adversarial multi-statement SQL transactions, rollback/disconnect attacks & relational UPSERT+JOIN+GROUP BY
local rollback_modes = { "explicit", "disconnect" }
local transfer_amts = { 25, 50, 100, 150 }

action("tx_transfer", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local src = draw.int(1, 4)
  local dst = ((src + draw.int(0, 2)) % 4) + 1
  local amt = draw.pick(transfer_amts)
  return { method = "POST", path = "/action/tx_transfer?src=" .. src .. "&dst=" .. dst .. "&amt=" .. amt }
end)

action("tx_rollback", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local mode = draw.pick(rollback_modes)
  return { method = "POST", path = "/action/tx_rollback?mode=" .. mode }
end)

action("sql_upsert_agg", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local k = draw.pick(cas_keys)
  return { method = "POST", path = "/action/sql_upsert_agg?key=" .. k }
end)

-- Live DDL + secondary/composite/partial index + ALTER TABLE + atomic rollback chaos workload
local ddl_index_slots = { "grp_val", "val", "active_tag" }
local ddl_groups = { "alpha", "beta", "gamma" }

action("ddl_index_toggle", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local idx = draw.pick(ddl_index_slots)
  return { method = "POST", path = "/action/ddl_index_toggle?idx=" .. idx }
end)

action("ddl_dml_indexed", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local grp = draw.pick(ddl_groups)
  return { method = "POST", path = "/action/ddl_dml_indexed?grp=" .. grp }
end)

action("ddl_table_lifecycle", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  return { method = "POST", path = "/action/ddl_table_lifecycle" }
end)

action("bulk_insert", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.bulk_inserts_ok < 6 end,
}, function(draw)
  return { method = "POST", path = "/action/bulk_insert" }
end)

-- Dynamic cluster membership changes (join Voter/Worker & remove under live SQL + faults!)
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

-- Safety, RPO=0, Linearizability, ACID Conservation of Money, Isolation, CoW Branch Isolation & Zombie Fencing
always("RPO=0: zero acknowledged SQL commits ever lost across crashes, wipes & S3 compaction", function(r)
  return r.obs.rpo_lost == 0
end)

always("removed node IDs are never reused across dynamic join/remove cycles", function(r)
  return r.obs.node_id_reuse_violation == 0
end)

always("ACID Conservation of Money: SUM(accounts.bal) == 4000 and MIN(bal) >= 0 on every node & branch", function(r)
  return r.obs.conservation_violation == 0
end)

always("ACID Isolation: zero uncommitted, rolled-back, or mid-txn disconnected writes ever visible", function(r)
  return r.obs.dirty_read_violation == 0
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

always("O(1) CoW branches stay strictly isolated from parent and siblings", function(r)
  return r.obs.branch_isolation_violation == 0
end)

always("zero stale-token zombie compute WAL writes ever accepted by Safekeepers", function(r)
  return r.obs.zombie_accepted == 0
end)

always("compute fencing tokens are strictly monotonic", function(r)
  return r.obs.fence_regression == 0
end)

always("PK/UNIQUE IndexScan always matches unindexed SeqScan under crashes, wipes & compaction", function(r)
  return r.obs.index_consistency_violation == 0
end)

always("Equi-join HashJoin always matches NestedLoop oracle under live writes & faults", function(r)
  return r.obs.join_consistency_violation == 0
end)

always("Auto-GC and binary layers never break AT LSN time-travel reads", function(r)
  return r.obs.time_travel_violation == 0
end)

always("DDL + secondary/partial index lifecycle preserves ACID atomicity, isolation, checksums & IndexScan == SeqScan under faults", function(r)
  return r.obs.ddl_consistency_violation == 0
end)

always("multi-page incremental tail-append bulk inserts preserve exact batch counts and zero corruption", function(r)
  return r.obs.bulk_consistency_violation == 0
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
reply("branch_and_write", "branch_and_write returns clean status", clean_status)
reply("compact_and_gc", "compact_and_gc returns clean status", clean_status)
reply("suspend_and_wake", "suspend_and_wake returns clean status", clean_status)
reply("wipe_compute", "wipe_compute returns clean status", clean_status)
reply("zombie_write", "zombie_write returns clean status", clean_status)
reply("tx_transfer", "tx_transfer returns clean status", clean_status)
reply("tx_rollback", "tx_rollback returns clean status", clean_status)
reply("sql_upsert_agg", "sql_upsert_agg returns clean status", clean_status)
reply("node_join", "node_join returns clean status", clean_status)
reply("node_remove", "node_remove returns clean status", clean_status)
reply("ddl_index_toggle", "ddl_index_toggle returns clean status", clean_status)
reply("ddl_dml_indexed", "ddl_dml_indexed returns clean status", clean_status)
reply("ddl_table_lifecycle", "ddl_table_lifecycle returns clean status", clean_status)
reply("bulk_insert", "bulk_insert returns clean status", clean_status)

-- Liveness & convergence after faults heal
eventually("all active Mini-Neon cluster nodes converge with 100% of acknowledged commits", function(r)
  return r.obs.converged == true
end)

-- Reachability goals
sometimes("multiple ACID SQL commits persisted via Multi-Raft Safekeeper", function(r)
  return r.obs.acked_writes >= 4
end)

sometimes("dynamically joined a new stateless compute node and served linearizable SQL", function(r)
  return r.obs.node_joins_ok >= 1 and r.obs.n4_sql_ok >= 1
end)

sometimes("dynamically removed a node from the live Mini-Neon cluster and preserved quorum", function(r)
  return r.obs.node_removes_ok >= 1
end)

sometimes("multi-statement ACID bank transfers committed under faults", function(r)
  return r.obs.tx_transfers_ok >= 3
end)

sometimes("explicit rollback and mid-txn disconnect attacks survived cleanly", function(r)
  return r.obs.tx_rollbacks_ok >= 2
end)

sometimes("ON CONFLICT DO UPDATE upserts and JOIN/GROUP BY queries succeeded", function(r)
  return r.obs.upsert_agg_ok >= 2
end)

sometimes("SQL CAS and direct pgwire reads exercised", function(r)
  return r.obs.cas_acked >= 2 and r.obs.sql_reads >= 2
end)

sometimes("O(1) CoW branch created and written in isolation", function(r)
  return r.obs.branches >= 1
end)

sometimes("scale-to-zero suspend and transparent wake-on-connect succeeded", function(r)
  return r.obs.suspend_wake_ok >= 1
end)

sometimes("S3 ImageLayer compaction and branch-safe GC succeeded", function(r)
  return r.obs.compact_gc_ok >= 1
end)

sometimes("DDL table/index create, alter, drop & indexed DML chaos succeeded under faults", function(r)
  return r.obs.ddl_ops_ok >= 3 and r.obs.ddl_index_toggles_ok >= 1 and r.obs.ddl_table_lifecycles_ok >= 1
end)

sometimes("multi-page bulk inserts exercised incremental tail-page appends under faults", function(r)
  return r.obs.bulk_inserts_ok >= 2
end)

-- Real container faults (including S3 network partition and dynamic node n4 crashes!)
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
fault { cut = { "n1", "s3" } }
fault { slow = "n1", ms = 120 }
