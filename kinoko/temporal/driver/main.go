// Kinoko DST driver exercising the real Temporal Go SDK v1.43.0 against a 3-node
// Alakir Mini-Temporal cluster (:7233) + S3 under kills, pauses, and network partitions.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	tlog "go.temporal.io/sdk/log"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	namespace = "dst"
	taskQueue = "dst-q"
)

// ---------- Workflows & Activities ----------

func HelloWorkflow(ctx workflow.Context, name string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 6 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    150 * time.Millisecond,
			BackoffCoefficient: 1.5,
			MaximumInterval:    1 * time.Second,
			MaximumAttempts:    8,
		},
	})
	var out string
	if err := workflow.ExecuteActivity(ctx, HelloActivity, name).Get(ctx, &out); err != nil {
		return "", err
	}
	return out, nil
}

func HelloActivity(_ context.Context, name string) (string, error) {
	return "Hello, " + name + "!", nil
}

type RetryInput struct {
	Key            string
	NonRetryable   bool
}

var (
	retryMu         sync.Mutex
	retryAttempts   = map[string]int{}
	nonRetryCounts  = map[string]int{}
	nonRetryFirstAt = map[string]time.Time{}
)

func RetryWorkflow(ctx workflow.Context, in RetryInput) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 6 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:        200 * time.Millisecond,
			BackoffCoefficient:     2.0,
			MaximumInterval:        2 * time.Second,
			MaximumAttempts:        6,
			NonRetryableErrorTypes: []string{"BadEventPayload"},
		},
	})
	var out string
	if err := workflow.ExecuteActivity(ctx, FlakyActivity, in).Get(ctx, &out); err != nil {
		return "", err
	}
	return out, nil
}

func FlakyActivity(_ context.Context, in RetryInput) (string, error) {
	retryMu.Lock()
	defer retryMu.Unlock()
	if in.NonRetryable {
		nonRetryCounts[in.Key]++
		if nonRetryCounts[in.Key] == 1 {
			nonRetryFirstAt[in.Key] = time.Now()
		} else if time.Since(nonRetryFirstAt[in.Key]) < 5*time.Second {
			// A retry within <5s (vs 6s StartToCloseTimeout when RespondActivityTaskFailed is
			// dropped on a killed server) proves the server violated NonRetryableErrorTypes!
			drv.nonRetryableViolations.Add(1)
		}
		return "", temporal.NewNonRetryableApplicationError("corrupt payload", "BadEventPayload", nil)
	}
	retryAttempts[in.Key]++
	n := retryAttempts[in.Key]
	if n == 1 {
		return "", fmt.Errorf("transient failure attempt 1 for %s", in.Key)
	}
	return fmt.Sprintf("ok:%s:%d", in.Key, n), nil
}

func ChildSleepWorkflow(ctx workflow.Context, val int) (int, error) {
	if err := workflow.Sleep(ctx, 120*time.Millisecond); err != nil {
		return 0, err
	}
	return val * 2, nil
}

func ParentSignalWorkflow(ctx workflow.Context, val int) (string, error) {
	childCtx := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
		TaskQueue: taskQueue,
	})
	var doubled int
	if err := workflow.ExecuteChildWorkflow(childCtx, ChildSleepWorkflow, val).Get(ctx, &doubled); err != nil {
		return "", err
	}
	var decision string
	sigCh := workflow.GetSignalChannel(ctx, "review")
	sel := workflow.NewSelector(ctx)
	sel.AddReceive(sigCh, func(c workflow.ReceiveChannel, _ bool) {
		c.Receive(ctx, &decision)
	})
	sel.AddFuture(workflow.NewTimer(ctx, 5*time.Minute), func(_ workflow.Future) {
		decision = "timed-out"
	})
	sel.Select(ctx)
	return fmt.Sprintf("doubled=%d,decision=%s", doubled, decision), nil
}

// ---------- Driver State ----------

type PendingParent struct {
	WorkflowID string
	Run        client.WorkflowRun
	Evicted    bool
}

type Driver struct {
	apiNodes      []string
	temporalNodes []string
	apiToken      string
	httpClient    *http.Client

	mu                 sync.Mutex
	ready              bool
	clients            []client.Client
	workers            []worker.Worker
	pendingParents     []*PendingParent
	shardLeaders       map[int]int
	scheduleCreated    bool
	scheduleSeq        int
	wfSeq              atomic.Int64
	helloOK            atomic.Int64
	retryOK            atomic.Int64
	nonRetryableOK     atomic.Int64
	parentSignalOK     atomic.Int64
	evictedWakeOK      atomic.Int64
	scheduleOpsOK      atomic.Int64
	failoverObserved   atomic.Bool
	integrityViol      atomic.Int64
	nonRetryableViol   atomic.Int64
	dupWfViol          atomic.Int64
	dupSchedViol       atomic.Int64
	splitBrainViol     atomic.Int64
	nonRetryableViolations atomic.Int64
}

var drv *Driver

func newDriver() *Driver {
	apiNodes := splitEnv("ALAKIR_NODES", "n1:7400,n2:7400,n3:7400")
	tempNodes := splitEnv("TEMPORAL_NODES", "n1:7233,n2:7233,n3:7233")
	return &Driver{
		apiNodes:      apiNodes,
		temporalNodes: tempNodes,
		apiToken:      os.Getenv("API_TOKEN"),
		httpClient:    &http.Client{Timeout: 3 * time.Second},
		shardLeaders:  map[int]int{},
	}
}

func splitEnv(key, def string) []string {
	v := os.Getenv(key)
	if v == "" {
		v = def
	}
	var out []string
	for _, p := range strings.Split(v, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func (d *Driver) apiGetJSON(node, path string, dst any) error {
	req, err := http.NewRequest("GET", "http://"+node+path, nil)
	if err != nil {
		return err
	}
	if d.apiToken != "" {
		req.Header.Set("Authorization", "Bearer "+d.apiToken)
	}
	resp, err := d.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(b))
	}
	return json.NewDecoder(resp.Body).Decode(dst)
}

func (d *Driver) apiPostJSON(node, path string, body string) (int, []byte, error) {
	req, err := http.NewRequest("POST", "http://"+node+path, strings.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if d.apiToken != "" {
		req.Header.Set("Authorization", "Bearer "+d.apiToken)
	}
	resp, err := d.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b, nil
}

func grpcTarget(hp string) string {
	if strings.Contains(hp, "://") {
		return hp
	}
	return "passthrough:///" + hp
}

func (d *Driver) ensureReady() bool {
	d.mu.Lock()
	if d.ready {
		d.mu.Unlock()
		return true
	}
	d.mu.Unlock()

	// 1. Wait until all 3 cluster nodes are joined and a leader exists.
	hasLeader := false
	for _, node := range d.apiNodes {
		var st struct {
			IsLeader bool  `json:"is_leader"`
			Voters   []any `json:"voters"`
			State    struct {
				Nodes map[string]any `json:"nodes"`
			} `json:"state"`
		}
		if err := d.apiGetJSON(node, "/v1/state", &st); err == nil {
			if st.IsLeader && len(st.Voters) >= 3 && len(st.State.Nodes) >= 3 {
				hasLeader = true
				break
			}
		} else {
			fmt.Fprintf(os.Stderr, "[ready] api %s err: %v\n", node, err)
		}
	}
	if !hasLeader {
		fmt.Fprintf(os.Stderr, "[ready] waiting for 3-voter leader\n")
		return false
	}

	logger := tlog.NewStructuredLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})))
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 2. Register namespace `dst` via NamespaceClient (triggers lazy 8-shard DO bootstrap!).
	nc, err := client.NewNamespaceClient(client.Options{HostPort: grpcTarget(d.temporalNodes[0]), Logger: logger})
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ready] NewNamespaceClient err: %v\n", err)
		return false
	}
	defer nc.Close()
	err = nc.Register(ctx, &workflowservice.RegisterNamespaceRequest{
		Namespace:                        namespace,
		WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	})
	if err != nil && !errors.As(err, new(*serviceerror.NamespaceAlreadyExists)) {
		fmt.Fprintf(os.Stderr, "[ready] RegisterNamespace(%s) err: %T: %v\n", d.temporalNodes[0], err, err)
		return false
	}
	if _, err := nc.Describe(ctx, namespace); err != nil {
		fmt.Fprintf(os.Stderr, "[ready] DescribeNamespace err: %T: %v\n", err, err)
		return false
	}

	// 3. Dial all 3 Temporal gRPC endpoints and start a Go SDK worker on each!
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.ready {
		return true
	}
	var clients []client.Client
	var workers []worker.Worker
	for i, hp := range d.temporalNodes {
		c, err := client.Dial(client.Options{
			HostPort:  grpcTarget(hp),
			Namespace: namespace,
			Identity:  fmt.Sprintf("dst-worker-%d", i+1),
			Logger:    logger,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "[ready] client.Dial(%s) err: %v\n", hp, err)
			for _, oc := range clients {
				oc.Close()
			}
			return false
		}
		w := worker.New(c, taskQueue, worker.Options{
			MaxConcurrentWorkflowTaskPollers: 2,
			MaxConcurrentActivityTaskPollers: 2,
		})
		w.RegisterWorkflow(HelloWorkflow)
		w.RegisterActivity(HelloActivity)
		w.RegisterWorkflow(RetryWorkflow)
		w.RegisterActivity(FlakyActivity)
		w.RegisterWorkflow(ChildSleepWorkflow)
		w.RegisterWorkflow(ParentSignalWorkflow)
		if err := w.Start(); err != nil {
			fmt.Fprintf(os.Stderr, "[ready] worker.Start(%s) err: %v\n", hp, err)
			c.Close()
			for _, ow := range workers {
				ow.Stop()
			}
			for _, oc := range clients {
				oc.Close()
			}
			return false
		}
		clients = append(clients, c)
		workers = append(workers, w)
	}
	d.clients = clients
	d.workers = workers
	d.ready = true
	fmt.Fprintf(os.Stderr, "[ready] Temporal 3-node cluster + 3 Go SDK workers READY!\n")
	return true
}

func (d *Driver) clientAt(idx int) client.Client {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.clients) == 0 {
		return nil
	}
	return d.clients[idx%len(d.clients)]
}

func (d *Driver) pickNodeIdx(r *http.Request) int {
	n, err := strconv.Atoi(r.URL.Query().Get("node"))
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func checkNonDeterministic(err error) {
	if err == nil {
		return
	}
	s := err.Error()
	if strings.Contains(s, "NonDeterministic") || strings.Contains(s, "mismatch") {
		drv.integrityViol.Add(1)
	}
}

// ---------- Actions ----------

func (d *Driver) handleHello(w http.ResponseWriter, r *http.Request) {
	idx := d.pickNodeIdx(r)
	c := d.clientAt(idx)
	if c == nil {
		w.WriteHeader(503)
		return
	}
	seq := d.wfSeq.Add(1)
	wfID := fmt.Sprintf("hello-%d", seq)
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()

	we, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        wfID,
		TaskQueue: taskQueue,
	}, HelloWorkflow, wfID)
	if err != nil {
		w.WriteHeader(503)
		return
	}
	var out string
	if err := we.Get(ctx, &out); err != nil {
		checkNonDeterministic(err)
		w.WriteHeader(503)
		return
	}
	want := "Hello, " + wfID + "!"
	if out != want {
		d.integrityViol.Add(1)
	} else {
		d.helloOK.Add(1)
	}
	w.WriteHeader(200)
}

func (d *Driver) handleRetry(w http.ResponseWriter, r *http.Request) {
	idx := d.pickNodeIdx(r)
	c := d.clientAt(idx)
	if c == nil {
		w.WriteHeader(503)
		return
	}
	bad := r.URL.Query().Get("bad") == "1"
	seq := d.wfSeq.Add(1)
	key := fmt.Sprintf("r-%d", seq)
	wfID := fmt.Sprintf("retry-%d", seq)
	ctx, cancel := context.WithTimeout(r.Context(), 9*time.Second)
	defer cancel()

	we, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        wfID,
		TaskQueue: taskQueue,
	}, RetryWorkflow, RetryInput{Key: key, NonRetryable: bad})
	if err != nil {
		w.WriteHeader(503)
		return
	}
	var out string
	err = we.Get(ctx, &out)
	if bad {
		if err == nil {
			d.integrityViol.Add(1)
		} else {
			checkNonDeterministic(err)
			if strings.Contains(err.Error(), "BadEventPayload") {
				d.nonRetryableOK.Add(1)
			}
		}
		w.WriteHeader(200)
		return
	}
	if err != nil {
		checkNonDeterministic(err)
		w.WriteHeader(503)
		return
	}
	if !strings.HasPrefix(out, "ok:"+key+":") {
		d.integrityViol.Add(1)
	} else {
		d.retryOK.Add(1)
	}
	w.WriteHeader(200)
}

func isTransientRpcErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	if errors.As(err, new(*serviceerror.Unavailable)) ||
		errors.As(err, new(*serviceerror.DeadlineExceeded)) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "unavailable") ||
		strings.Contains(msg, "deadline") ||
		strings.Contains(msg, "connection") ||
		strings.Contains(msg, "transport is closing") ||
		strings.Contains(msg, "eof") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "reset by peer")
}

func (d *Driver) handleStartParent(w http.ResponseWriter, r *http.Request) {
	idx := d.pickNodeIdx(r)
	c := d.clientAt(idx)
	if c == nil {
		w.WriteHeader(503)
		return
	}
	seq := d.wfSeq.Add(1)
	wfID := fmt.Sprintf("parent-%d", seq)
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()

	we, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        wfID,
		TaskQueue: taskQueue,
	}, ParentSignalWorkflow, 21)
	if err != nil {
		w.WriteHeader(503)
		return
	}

	// Verify duplicate running WorkflowID is rejected with WorkflowExecutionAlreadyStarted!
	_, dupErr := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:                                       wfID,
		TaskQueue:                                taskQueue,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
	}, ParentSignalWorkflow, 21)
	if dupErr == nil {
		fmt.Fprintf(os.Stderr, "[VIOLATION] dupWorkflow(%s) returned nil error!\n", wfID)
		d.dupWfViol.Add(1)
	} else if !errors.As(dupErr, new(*serviceerror.WorkflowExecutionAlreadyStarted)) && !isTransientRpcErr(dupErr) {
		fmt.Fprintf(os.Stderr, "[VIOLATION] dupWorkflow(%s) unexpected err: %T: %v\n", wfID, dupErr, dupErr)
		d.dupWfViol.Add(1)
	}

	d.mu.Lock()
	d.pendingParents = append(d.pendingParents, &PendingParent{
		WorkflowID: wfID,
		Run:        we,
	})
	d.mu.Unlock()
	w.WriteHeader(200)
}

func (d *Driver) handleEvictParent(w http.ResponseWriter, _ *http.Request) {
	d.mu.Lock()
	var target *PendingParent
	for _, p := range d.pendingParents {
		if !p.Evicted {
			target = p
			break
		}
	}
	d.mu.Unlock()
	if target == nil {
		w.WriteHeader(200)
		return
	}
	objID := url.PathEscape(namespace + "/" + target.WorkflowID)
	path := "/v1/do/_temporal/Workflow/" + objID + "/evict"
	for _, node := range d.apiNodes {
		code, _, err := d.apiPostJSON(node, path, "{}")
		if err == nil && code == 200 {
			d.mu.Lock()
			target.Evicted = true
			d.mu.Unlock()
			w.WriteHeader(200)
			return
		}
	}
	w.WriteHeader(503)
}

func (d *Driver) handleSignalParent(w http.ResponseWriter, r *http.Request) {
	idx := d.pickNodeIdx(r)
	c := d.clientAt(idx)
	if c == nil {
		w.WriteHeader(503)
		return
	}
	d.mu.Lock()
	if len(d.pendingParents) == 0 {
		d.mu.Unlock()
		w.WriteHeader(200)
		return
	}
	target := d.pendingParents[0]
	d.mu.Unlock()

	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	if err := c.SignalWorkflow(ctx, target.WorkflowID, "", "review", "approved"); err != nil {
		w.WriteHeader(503)
		return
	}
	var out string
	if err := target.Run.Get(ctx, &out); err != nil {
		checkNonDeterministic(err)
		w.WriteHeader(503)
		return
	}
	if out == "doubled=42,decision=approved" {
		d.parentSignalOK.Add(1)
		if target.Evicted {
			d.evictedWakeOK.Add(1)
		}
	} else if out != "doubled=42,decision=timed-out" {
		fmt.Fprintf(os.Stderr, "[VIOLATION] signalParent(%s) unexpected output: %q\n", target.WorkflowID, out)
		d.integrityViol.Add(1)
	}
	d.mu.Lock()
	for i, p := range d.pendingParents {
		if p.WorkflowID == target.WorkflowID {
			d.pendingParents = append(d.pendingParents[:i], d.pendingParents[i+1:]...)
			break
		}
	}
	d.mu.Unlock()
	w.WriteHeader(200)
}

func (d *Driver) handleSchedule(w http.ResponseWriter, r *http.Request) {
	idx := d.pickNodeIdx(r)
	c := d.clientAt(idx)
	if c == nil {
		w.WriteHeader(503)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	sc := c.ScheduleClient()
	schedID := "dst-daily-sched"

	d.mu.Lock()
	created := d.scheduleCreated
	d.mu.Unlock()

	if !created {
		_, err := sc.Create(ctx, client.ScheduleOptions{
			ID:   schedID,
			Spec: client.ScheduleSpec{CronExpressions: []string{"0 17 * * *"}, TimeZoneName: "UTC"},
			Action: &client.ScheduleWorkflowAction{
				ID:        "sched-hello",
				Workflow:  HelloWorkflow,
				Args:      []any{"cron"},
				TaskQueue: taskQueue,
			},
			Overlap: enums.SCHEDULE_OVERLAP_POLICY_SKIP,
		})
		if err != nil && !errors.Is(err, temporal.ErrScheduleAlreadyRunning) {
			w.WriteHeader(503)
			return
		}
		d.mu.Lock()
		d.scheduleCreated = true
		d.mu.Unlock()
	}

	// Verify duplicate Create returns temporal.ErrScheduleAlreadyRunning.
	_, dupErr := sc.Create(ctx, client.ScheduleOptions{
		ID:   schedID,
		Spec: client.ScheduleSpec{CronExpressions: []string{"0 17 * * *"}, TimeZoneName: "UTC"},
		Action: &client.ScheduleWorkflowAction{
			ID:        "sched-hello",
			Workflow:  HelloWorkflow,
			Args:      []any{"cron"},
			TaskQueue: taskQueue,
		},
		Overlap: enums.SCHEDULE_OVERLAP_POLICY_SKIP,
	})
	if dupErr == nil {
		fmt.Fprintf(os.Stderr, "[VIOLATION] dupSchedule(%s) returned nil error!\n", schedID)
		d.dupSchedViol.Add(1)
	} else if !errors.Is(dupErr, temporal.ErrScheduleAlreadyRunning) && !isTransientRpcErr(dupErr) {
		fmt.Fprintf(os.Stderr, "[VIOLATION] dupSchedule(%s) unexpected err: %T: %v\n", schedID, dupErr, dupErr)
		d.dupSchedViol.Add(1)
	}

	// Update schedule overlap policy.
	err := sc.GetHandle(ctx, schedID).Update(ctx, client.ScheduleUpdateOptions{
		DoUpdate: func(in client.ScheduleUpdateInput) (*client.ScheduleUpdate, error) {
			s := in.Description.Schedule
			if s.Policy.Overlap == enums.SCHEDULE_OVERLAP_POLICY_SKIP {
				s.Policy.Overlap = enums.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
			} else {
				s.Policy.Overlap = enums.SCHEDULE_OVERLAP_POLICY_SKIP
			}
			return &client.ScheduleUpdate{Schedule: &s}, nil
		},
	})
	if err != nil {
		w.WriteHeader(503)
		return
	}
	d.scheduleOpsOK.Add(1)
	w.WriteHeader(200)
}

// ---------- Observer ----------

func (d *Driver) handleObserve(w http.ResponseWriter, _ *http.Request) {
	type shardStatus struct {
		ShardID int  `json:"shard_id"`
		Leader  *int `json:"leader"`
		Term    int  `json:"term"`
		IsLeader bool `json:"is_leader"`
	}

	hasLeader := false
	// Check for single-writer split-brain: no shard can have 2 distinct leaders in the same term!
	type shardTerm struct{ shard, term int }
	claimed := map[shardTerm]int{}

	for idx, node := range d.apiNodes {
		var st struct {
			IsLeader bool `json:"is_leader"`
		}
		if err := d.apiGetJSON(node, "/v1/state", &st); err == nil && st.IsLeader {
			hasLeader = true
		}
		var shards []shardStatus
		if err := d.apiGetJSON(node, "/v1/do/shards", &shards); err == nil {
			for _, sh := range shards {
				if sh.Leader != nil {
					d.mu.Lock()
					if prev, ok := d.shardLeaders[sh.ShardID]; ok && prev != *sh.Leader {
						d.failoverObserved.Store(true)
					}
					d.shardLeaders[sh.ShardID] = *sh.Leader
					d.mu.Unlock()
				}
				if sh.IsLeader && sh.Term > 0 {
					key := shardTerm{sh.ShardID, sh.Term}
					if prev, ok := claimed[key]; ok && prev != idx+1 {
						d.splitBrainViol.Add(1)
					}
					claimed[key] = idx + 1
				}
			}
		}
	}

	d.mu.Lock()
	pendingParents := len(d.pendingParents)
	d.mu.Unlock()

	phase := "init"
	if d.parentSignalOK.Load() > 0 && d.evictedWakeOK.Load() > 0 && d.scheduleOpsOK.Load() > 0 {
		phase = "all_covered"
	} else if d.helloOK.Load() > 0 && d.retryOK.Load() > 0 {
		phase = "active"
	}

	out := map[string]any{
		"has_leader":               hasLeader,
		"phase":                    phase,
		"pending_parents":          pendingParents,
		"hello_ok":                 d.helloOK.Load(),
		"retry_ok":                 d.retryOK.Load(),
		"non_retryable_ok":         d.nonRetryableOK.Load(),
		"parent_signal_ok":         d.parentSignalOK.Load(),
		"evicted_wake_ok":          d.evictedWakeOK.Load(),
		"schedule_ops_ok":          d.scheduleOpsOK.Load(),
		"failover_observed":        d.failoverObserved.Load(),
		"integrity_violations":     d.integrityViol.Load(),
		"non_retryable_violations": d.nonRetryableViolations.Load(),
		"dup_wf_violations":        d.dupWfViol.Load(),
		"dup_schedule_violations":  d.dupSchedViol.Load(),
		"split_brain_violations":   d.splitBrainViol.Load(),
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (d *Driver) isReady() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.ready
}

func main() {
	drv = newDriver()
	go func() {
		for !drv.ensureReady() {
			time.Sleep(500 * time.Millisecond)
		}
	}()
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(200)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) {
		if drv.isReady() {
			w.WriteHeader(200)
			_, _ = w.Write([]byte("ready"))
		} else {
			w.WriteHeader(503)
			_, _ = w.Write([]byte("not ready"))
		}
	})
	mux.HandleFunc("/observe", drv.handleObserve)
	mux.HandleFunc("/action/hello", drv.handleHello)
	mux.HandleFunc("/action/retry", drv.handleRetry)
	mux.HandleFunc("/action/start_parent", drv.handleStartParent)
	mux.HandleFunc("/action/signal_parent", drv.handleSignalParent)
	mux.HandleFunc("/action/evict_parent", drv.handleEvictParent)
	mux.HandleFunc("/action/schedule", drv.handleSchedule)

	srv := &http.Server{
		Addr:              ":9000",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil {
		fmt.Fprintf(os.Stderr, "temporal_driver exit: %v\n", err)
		os.Exit(1)
	}
}
