-- 3-voter + dynamic worker Alakir Elm-Wasm Durable Objects on Mini-Neon DST model
-- Verifies PROPERTIES.md §9 under container kills, SIGSTOP pauses, node/S3 partitions & latency.

config {
  ready_deadline_s = 120,
  observe_ms = 200,
  settle_s = 14,
  max_fault_s = 5,
}

setup("driver ready", "client", "until python3 -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:9000/health', timeout=1)\" 2>/dev/null; do sleep 0.2; done")
setup("3-voter DO cluster + S3 + Wasm worker ready", "client", "until python3 -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:9000/ready', timeout=5)\" 2>/dev/null; do sleep 0.3; done")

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

local wf_ids = { "wf-1", "wf-2", "wf-3" }
local transfer_amts = { 25, 50, 100, 150 }

action("do_inc", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local id = draw.pick(wf_ids)
  local n = draw.int(0, 2)
  return { method = "POST", path = "/action/do_inc?id=" .. id .. "&node=" .. n }
end)

action("do_view", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local id = draw.pick(wf_ids)
  local n = draw.int(0, 3)
  return { method = "POST", path = "/action/do_view?id=" .. id .. "&node=" .. n }
end)

action("bank_transfer", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local src = draw.int(1, 4)
  local dst = ((src + draw.int(0, 2)) % 4) + 1
  local amt = draw.pick(transfer_amts)
  return { method = "POST", path = "/action/bank_transfer?src=" .. src .. "&dst=" .. dst .. "&amt=" .. amt }
end)

action("workflow_fetch", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local id = draw.pick(wf_ids)
  return { method = "POST", path = "/action/workflow_fetch?id=" .. id }
end)

action("schedule_alarm", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local id = draw.pick(wf_ids)
  return { method = "POST", path = "/action/schedule_alarm?id=" .. id }
end)

action("fork_and_check", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.acked_updates >= 2 and r.obs.forks_ok < 4 end,
}, function(draw)
  local id = draw.pick(wf_ids)
  return { method = "POST", path = "/action/fork?id=" .. id }
end)

action("evict_and_wake", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.acked_updates >= 1 end,
}, function(draw)
  local id = draw.pick(wf_ids)
  return { method = "POST", path = "/action/evict_wake?id=" .. id }
end)

action("compact_shard", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.acked_updates >= 2 end,
}, function(draw)
  local s = draw.int(0, 7)
  return { method = "POST", path = "/action/compact?shard=" .. s }
end)

action("zombie_step", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.max_fence_token >= 2 end,
}, function(draw)
  local id = draw.pick(wf_ids)
  return { method = "POST", path = "/action/zombie_step?id=" .. id }
end)

action("wasm_runaway", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local id = draw.pick(wf_ids)
  return { method = "POST", path = "/action/wasm_runaway?id=" .. id }
end)

action("node_join", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.has_leader == true and r.obs.n4_in_cluster == false end,
}, function(draw)
  local role = draw.pick({ "worker", "voter" })
  return { method = "POST", path = "/action/node_join?role=" .. role }
end)

action("node_remove", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.has_leader == true and r.obs.n4_in_cluster == true end,
}, function(draw)
  return { method = "POST", path = "/action/node_remove" }
end)

action("raft_backup", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.has_leader == true end,
}, function(draw)
  return { method = "POST", path = "/action/raft_backup" }
end)

-- 12 Safety Invariants (always)
always("single-writer DO ownership (zero split-brain)", function(r)
  return r.obs.split_brain_violation == 0
end)

always("per-shard fencing tokens are strictly monotonic across takeovers and EvictDormant", function(r)
  return r.obs.fence_regression == 0
end)

always("zero stale-token zombie CommitSteps accepted", function(r)
  return r.obs.zombie_accepted == 0
end)

always("RPO=0: zero acknowledged DO updates lost across crashes, pauses, S3 cuts, and eviction", function(r)
  return r.obs.rpo_lost == 0
end)

always("strict linearizability: zero stale views or divergent states", function(r)
  return r.obs.linearizability_violation == 0
end)

always("cross-shard Conservation of Money: SUM(balances) + in_flight == 4000 and zero double credits", function(r)
  return r.obs.conservation_violation == 0 and r.obs.double_credit_violation == 0
end)

always("atomic step invariant: state, outbox, and alarms never half-applied", function(r)
  return r.obs.atomic_step_violation == 0
end)

always("time-travel AT LSN views and DO forks remain strictly immutable and isolated", function(r)
  return r.obs.time_travel_violation == 0 and r.obs.fork_isolation_violation == 0
end)

always("alarm safety: ClearDueAlarm never clobbers newly scheduled alarms", function(r)
  return r.obs.alarm_clobber_violation == 0
end)

always("Wasm fault isolation: fuel traps never crash daemon or corrupt DO state", function(r)
  return r.obs.wasm_isolation_violation == 0
end)

always("bounded memory: evicted DOs leave 0 active entries and layer_cache <= cap", function(r)
  return r.obs.memory_bound_violation == 0
end)

always("shard-level S3 packing: zero legacy unpacked per-DO timeline index PUTs", function(r)
  return r.obs.s3_legacy_timeline_puts == 0
end)

always("Core Raft S3 backups are encrypted (zero plaintext canary leak) and strictly monotonic", function(r)
  return r.obs.raft_backup_plaintext_leak == 0 and r.obs.raft_backup_regression == 0
end)

always("cluster-wide AWS S3 cost metrics aggregate accurately across nodes", function(r)
  return r.obs.cost_invariant_violation == 0
end)

-- Clean reply contracts
local function clean_status(asked, answer)
  if answer == nil or answer.err ~= nil then return true end
  local s = answer.result.status
  return s == 200 or s == 202 or s == 409 or s == 422 or s == 503 or s == 504
end

for _, act in ipairs({
  "do_inc", "do_view", "bank_transfer", "workflow_fetch", "schedule_alarm",
  "fork_and_check", "evict_and_wake", "compact_shard", "zombie_step",
  "wasm_runaway", "node_join", "node_remove", "raft_backup"
}) do
  reply(act, act .. " returns clean status", clean_status)
end

-- Liveness & Convergence (eventually)
eventually("all shards and Core Raft converge and sync cleanly to S3 with RPO=0", function(r)
  return r.obs.converged == true
    and r.obs.all_dos_flushed_to_s3 == true
    and r.obs.raft_backup_synced == true
end)

-- Reachability Goals (sometimes)
sometimes("multi-shard DO updates committed under faults", function(r)
  return r.obs.acked_updates >= 8
end)

sometimes("cross-shard BankAccount SendDo transfers completed", function(r)
  return r.obs.transfers_completed >= 3
end)

sometimes("durable HttpFetch workflow completed via Msg::EffectResult", function(r)
  return r.obs.workflows_completed >= 2
end)

sometimes("durable alarm fired and rescheduled without clobbering", function(r)
  return r.obs.alarms_completed >= 1
end)

sometimes("hibernation eviction and cold S3 wake preserved exact state", function(r)
  return r.obs.cold_s3_wakes >= 2
end)

sometimes("stateless worker n4 joined and served linearizable view", function(r)
  return r.obs.n4_view_ok >= 1
end)

sometimes("historical AT LSN view and DO fork verified", function(r)
  return r.obs.forks_ok >= 1
end)

sometimes("adversarial zombie step rejected and Wasm fuel trap contained", function(r)
  return r.obs.zombie_rejected >= 1 and r.obs.wasm_traps_contained >= 1
end)

sometimes("shard WAL + S3 compaction succeeded under load", function(r)
  return r.obs.compactions_ok >= 1
end)

sometimes("DO migrated to a new node after failure and committed updates", function(r)
  return r.obs.do_migrations >= 1 and r.obs.do_migrated_updates >= 1
end)

sometimes("dynamic 4th voter joined cleanly", function(r)
  return r.obs.n4_voter_joins >= 1
end)

sometimes("shard-level S3 packfiles and fenced manifests published under faults", function(r)
  return r.obs.s3_pack_puts >= 2 and r.obs.s3_manifest_puts >= 2
end)

sometimes("cold DO wakes and compactions fetched packed layers via HTTP 206 Range GET", function(r)
  return r.obs.s3_range_gets >= 1
end)

sometimes("DO auto-GC reclaimed dead S3 packfiles under load", function(r)
  return r.obs.s3_deletes >= 1
end)

sometimes("Core Raft encrypted S3 backups synced and manual backup succeeded under faults", function(r)
  return r.obs.s3_raft_backup_puts >= 2
    and r.obs.raft_manual_backups >= 1
    and r.obs.raft_backup_synced == true
end)

sometimes("AWS S3 cost tracker recorded both packed DO and Core Raft operations across cluster", function(r)
  return r.obs.costs_do_and_raft_tracked == true
end)

-- Real container faults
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
fault { cut = { "n2", "s3" } }
fault { slow = "n1", ms = 120 }
fault { slow = "s3", ms = 80 }
