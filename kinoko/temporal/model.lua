-- 3-voter Alakir Mini-Temporal (gRPC SDK v1.43.0 on Multi-Raft + S3 DO shards) DST model
-- Exercises real Temporal Go SDK workflows, retries, non-retryable errors, signals,
-- child workflows, sleep timers, S3 eviction/cold wake, and schedules under faults.

config {
  ready_deadline_s = 120,
  observe_ms = 200,
  settle_s = 16,
  max_fault_s = 5,
}

setup("driver ready", "client", "until python3 -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:9000/health', timeout=1)\" 2>/dev/null; do sleep 0.2; done")
setup("3-voter Temporal cluster + Go SDK workers ready", "client", "until python3 -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:9000/ready', timeout=5)\" 2>/dev/null; do sleep 0.3; done")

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

action("hello_workflow", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local n = draw.int(0, 2)
  return { method = "POST", path = "/action/hello?node=" .. n }
end)

action("retry_workflow", { http = { "client", "127.0.0.1", 9000 } }, function(draw)
  local n = draw.int(0, 2)
  local bad = draw.pick({ "0", "0", "1" })
  return { method = "POST", path = "/action/retry?node=" .. n .. "&bad=" .. bad }
end)

action("start_parent_signal", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.pending_parents < 3 end,
}, function(draw)
  local n = draw.int(0, 2)
  return { method = "POST", path = "/action/start_parent?node=" .. n }
end)

action("signal_parent", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.pending_parents > 0 end,
}, function(draw)
  local n = draw.int(0, 2)
  return { method = "POST", path = "/action/signal_parent?node=" .. n }
end)

action("evict_parent", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.pending_parents > 0 end,
}, function(draw)
  return { method = "POST", path = "/action/evict_parent" }
end)

action("schedule_ops", {
  http = { "client", "127.0.0.1", 9000 },
  when = function(r) return r.obs ~= nil and r.obs.schedule_ops_ok < 4 end,
}, function(draw)
  local n = draw.int(0, 2)
  return { method = "POST", path = "/action/schedule?node=" .. n }
end)

-- Safety Invariants (always)
always("zero replay non-determinism or output corruption", function(r)
  return r.obs == nil or r.obs.integrity_violations == 0
end)

always("non-retryable BadEventPayload never retried past attempt 1", function(r)
  return r.obs == nil or r.obs.non_retryable_violations == 0
end)

always("duplicate running WorkflowID always rejected with WorkflowExecutionAlreadyStarted", function(r)
  return r.obs == nil or r.obs.dup_wf_violations == 0
end)

always("duplicate Schedule always returns ErrScheduleAlreadyRunning", function(r)
  return r.obs == nil or r.obs.dup_schedule_violations == 0
end)

always("single-writer DO ownership across all 8 shards (zero split-brain)", function(r)
  return r.obs == nil or r.obs.split_brain_violations == 0
end)

-- Liveness / Coverage Goals (sometimes)
sometimes("HelloWorkflow completed via Go SDK", function(r)
  return r.obs ~= nil and r.obs.hello_ok >= 1
end)

sometimes("RetryWorkflow succeeded on attempt 2 via durable DO backoff alarm", function(r)
  return r.obs ~= nil and r.obs.retry_ok >= 1
end)

sometimes("NonRetryable BadEventPayload failed fast on attempt 1", function(r)
  return r.obs ~= nil and r.obs.non_retryable_ok >= 1
end)

sometimes("Parent+Child+Sleep+Signal workflow completed", function(r)
  return r.obs ~= nil and r.obs.parent_signal_ok >= 1
end)

sometimes("Evicted Temporal workflow cold-woke from S3 on signal and completed", function(r)
  return r.obs ~= nil and r.obs.evicted_wake_ok >= 1
end)

sometimes("Schedule created, duplicate rejected, and updated", function(r)
  return r.obs ~= nil and r.obs.schedule_ops_ok >= 1
end)

sometimes("Workflow completed after shard owner migration/failover", function(r)
  return r.obs ~= nil and r.obs.failover_observed == true and (r.obs.hello_ok + r.obs.parent_signal_ok) >= 2
end)

-- Convergence (eventually)
eventually("cluster settles with leader and zero integrity violations", function(r)
  return r.obs ~= nil
    and r.obs.has_leader == true
    and r.obs.integrity_violations == 0
    and r.obs.split_brain_violations == 0
end)

-- Real container kills, SIGSTOP pauses, network partitions, and latency
fault { down = "n1" }
fault { down = "n2" }
fault { down = "n3" }
fault { pause = "n1" }
fault { pause = "n2" }
fault { pause = "n3" }
fault { cut = { "n1", "n2" } }
fault { cut = { "n2", "n3" } }
fault { cut = { "n1", "n3" } }
fault { cut = { "n1", "s3" } }
fault { cut = { "n2", "s3" } }
fault { slow = "n1", ms = 120 }
fault { slow = "s3", ms = 80 }
