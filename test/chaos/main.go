// Command chaos runs the MVP chaos test against the Compose chaos stack:
// open-loop load while random workers and the server are SIGKILLed,
// Postgres is paused, and Toxiproxy injects latency and connection resets
// (on top of dfserver's own failpoints). It then stops the chaos, waits for
// the system to drain (the grace period), and checks the six invariants.
//
//	go run ./test/chaos --minutes 30        (make chaos)
//	go run ./test/chaos --minutes 3 --no-build
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Rathodyashraj/durable-flow/internal/bench"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
)

type config struct {
	minutes    float64
	rate       float64
	killEvery  time.Duration
	pauseEvery time.Duration
	pauseFor   time.Duration
	toxicEvery time.Duration
	toxics     bool
	grace      time.Duration
	workers    int
	replicas   int
	project    string
	build      bool
	fresh      bool
	down       bool
	out        string

	address, dbURL, fakepay, toxiproxy string
}

func main() {
	var c config
	flag.Float64Var(&c.minutes, "minutes", 30, "how long to run load under chaos")
	flag.Float64Var(&c.rate, "rate", 5, "workflow starts per second")
	flag.DurationVar(&c.killEvery, "kill-every", 15*time.Second, "mean time between SIGKILLs of a random worker or the server")
	flag.DurationVar(&c.pauseEvery, "pause-every", 3*time.Minute, "mean time between Postgres pauses (0 = never)")
	flag.DurationVar(&c.pauseFor, "pause-for", 10*time.Second, "how long Postgres stays paused")
	flag.DurationVar(&c.toxicEvery, "toxic-every", 45*time.Second, "mean time between Toxiproxy faults")
	flag.BoolVar(&c.toxics, "toxics", true, "inject Toxiproxy latency and resets")
	flag.DurationVar(&c.grace, "grace", 4*time.Minute, "max time to wait for runs to close after chaos stops")
	flag.IntVar(&c.workers, "workers", 2, "payment worker replicas in the stack")
	flag.IntVar(&c.replicas, "replicas", 1, "dfserver replicas; >1 puts Envoy in front and adds replica kills")
	flag.StringVar(&c.project, "project", "durableflow-chaos", "Compose project name")
	flag.BoolVar(&c.build, "build", true, "build images before starting")
	flag.BoolVar(&c.fresh, "fresh", true, "remove the previous chaos stack and its data first")
	flag.BoolVar(&c.down, "down", false, "tear the stack down afterwards (default: keep it for inspection)")
	flag.StringVar(&c.out, "out", "chaos-results", "directory for reports and logs")
	flag.StringVar(&c.address, "address", "http://localhost:27233", "dfserver (direct, not via Toxiproxy)")
	flag.StringVar(&c.dbURL, "db-url", "postgres://df:df@localhost:25432/durableflow?sslmode=disable", "DurableFlow database (direct)")
	flag.StringVar(&c.fakepay, "fakepay", "http://localhost:28090", "FakePay")
	flag.StringVar(&c.toxiproxy, "toxiproxy", "http://localhost:28474", "Toxiproxy API")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	pass, err := run(ctx, c)
	stop()
	if err != nil {
		log.Printf("chaos: %v", err)
		os.Exit(2)
	}
	if !pass {
		os.Exit(1)
	}
}

// event is one chaos action, for the report.
type event struct {
	At     time.Time `json:"at"`
	Action string    `json:"action"`
	Target string    `json:"target"`
}

type runner struct {
	c      config
	prefix string
	dir    string

	mu     sync.Mutex
	events []event
	toxics int            // counter for unique toxic names
	wg     sync.WaitGroup // pending restarts and toxic removals
}

func (r *runner) note(action, target string) {
	r.mu.Lock()
	r.events = append(r.events, event{At: time.Now(), Action: action, Target: target})
	r.mu.Unlock()
	log.Printf("chaos: %-8s %s", action, target)
}

func (r *runner) compose(ctx context.Context, args ...string) error {
	return r.composeEnv(ctx, nil, args...)
}

// composeEnv runs docker compose with extra environment (e.g. to switch
// dfserver's failpoints off for the grace period).
func (r *runner) composeEnv(ctx context.Context, env []string, args ...string) error {
	return dockerEnv(ctx, env, append(r.composeBase(), args...)...)
}

func (r *runner) composeBase() []string {
	base := []string{"compose", "-p", r.c.project, "-f", "deploy/docker-compose.yml", "-f", "deploy/docker-compose.chaos.yml"}
	if r.c.replicas > 1 {
		base = append(base, "-f", "deploy/docker-compose.chaos-scale.yml")
	}
	return base
}

func (r *runner) scaleArgs() []string {
	return []string{"--scale", fmt.Sprintf("worker=%d", r.c.workers), "--scale", fmt.Sprintf("dfserver=%d", r.c.replicas)}
}

func docker(ctx context.Context, args ...string) error { return dockerEnv(ctx, nil, args...) }

func dockerEnv(ctx context.Context, env []string, args ...string) error {
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, "docker", args...)
	if env != nil {
		cmd.Env = append(os.Environ(), env...)
	}
	cmd.Stdout = io.Discard
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

func (r *runner) container(svc string, n int) string {
	return fmt.Sprintf("%s-%s-%d", r.c.project, svc, n)
}

func run(ctx context.Context, c config) (bool, error) {
	stamp := time.Now().UTC().Format("20060102-150405")
	r := &runner{c: c, prefix: "chaos-" + stamp, dir: filepath.Join(c.out, stamp)}
	if err := os.MkdirAll(r.dir, 0o755); err != nil {
		return false, err
	}
	// One runner per stack: a second one (e.g. an orphan of an interrupted
	// run) would add its own load and kills and invalidate both runs.
	lock, err := os.OpenFile(filepath.Join(c.out, ".lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return false, err
	}
	defer func() { _ = lock.Close() }()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return false, fmt.Errorf("another chaos runner is using %s (lock: %w)", c.out, err)
	}
	if err := r.startStack(ctx); err != nil {
		return false, err
	}

	cl, err := client.Dial(client.Options{HostPort: c.address, Identity: "chaos-load"})
	if err != nil {
		return false, err
	}
	mf, err := os.Create(filepath.Join(r.dir, "manifest.jsonl"))
	if err != nil {
		return false, err
	}
	defer func() { _ = mf.Close() }()

	duration := time.Duration(c.minutes * float64(time.Minute))
	log.Printf("chaos: prefix=%s rate=%.1f/s for %v; results in %s", r.prefix, c.rate, duration, r.dir)
	loadDone := make(chan struct{})
	var (
		loadRes bench.LoadResult
		loadErr error
	)
	go func() {
		defer close(loadDone)
		loadRes, loadErr = bench.Load(ctx, bench.LoadConfig{
			Client: cl, Rate: c.rate, Duration: duration, Prefix: r.prefix, Manifest: mf,
		})
	}()

	chaosCtx, stopChaos := context.WithTimeout(ctx, duration)
	r.chaos(chaosCtx)
	stopChaos()
	log.Printf("chaos: stopped; healing the stack")
	// Read restart counts before healing: healing recreates dfserver (to turn
	// failpoints off), which resets Docker's counter.
	restarts := r.restartCounts(ctx)
	r.heal(context.WithoutCancel(ctx))
	<-loadDone
	if loadErr != nil {
		return false, fmt.Errorf("load: %w", loadErr)
	}
	log.Printf("chaos: load %d scheduled, %d acknowledged, %d start failures", loadRes.Scheduled, loadRes.Acknowledged, loadRes.StartFailed)

	conn, err := connect(ctx, c.dbURL)
	if err != nil {
		return false, err
	}
	defer func() { _ = conn.Close(context.Background()) }()
	drained := r.drain(ctx, conn)

	if _, err := mf.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	entries, err := bench.ReadManifest(mf)
	if err != nil {
		return false, err
	}
	rep, err := bench.Verify(ctx, bench.VerifyConfig{
		DB: conn, FakePayURL: c.fakepay, Prefix: r.prefix, Manifest: entries, LoadEnded: loadRes.Ended,
	})
	if err != nil {
		return false, fmt.Errorf("verify: %w", err)
	}

	summary := r.summary()
	fmt.Printf("\n== chaos run %s: %v at %.1f wf/s ==\n", r.prefix, duration, c.rate)
	fmt.Printf("chaos actions: %v\nrestart-policy restarts (failpoint crashes): %v\ndrained in: %v\n\n", summary, restarts, drained)
	rep.WriteTable(os.Stdout)

	full := map[string]any{
		"prefix": r.prefix, "config": map[string]any{
			"minutes": c.minutes, "rate": c.rate, "kill_every": c.killEvery.String(), "pause_every": c.pauseEvery.String(),
			"pause_for": c.pauseFor.String(), "toxics": c.toxics, "toxic_every": c.toxicEvery.String(), "workers": c.workers, "replicas": c.replicas,
		},
		"load": loadRes, "chaos_summary": summary, "failpoint_restarts": restarts,
		"drained_in": drained.String(), "events": r.events, "verify": rep,
	}
	b, _ := json.MarshalIndent(full, "", "  ")
	if err := os.WriteFile(filepath.Join(r.dir, "report.json"), b, 0o644); err != nil {
		return false, err
	}
	if !rep.Pass {
		r.saveLogs(context.WithoutCancel(ctx))
	}
	if c.down {
		_ = r.compose(context.WithoutCancel(ctx), "down", "-v")
	}
	return rep.Pass, nil
}

func (r *runner) startStack(ctx context.Context) error {
	if r.c.fresh {
		log.Printf("chaos: removing previous %s stack", r.c.project)
		if err := r.compose(ctx, "down", "-v", "--remove-orphans"); err != nil {
			return err
		}
	}
	args := append([]string{"up", "-d"}, r.scaleArgs()...)
	if r.c.build {
		args = append(args, "--build")
	}
	log.Printf("chaos: starting stack")
	if err := r.compose(ctx, args...); err != nil {
		return err
	}
	for _, u := range []string{r.c.address + "/readyz", r.c.fakepay + "/healthz", r.c.toxiproxy + "/version"} {
		if err := waitHTTP(ctx, u, 2*time.Minute); err != nil {
			return err
		}
	}
	return nil
}

func waitHTTP(ctx context.Context, url string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return fmt.Errorf("%s not ready after %v", url, timeout)
}

// expo returns an exponentially distributed delay with the given mean, so
// faults arrive as a Poisson process rather than on a predictable beat.
func expo(mean time.Duration) time.Duration {
	return time.Duration(rand.ExpFloat64() * float64(mean))
}

// chaos injects faults until ctx ends.
func (r *runner) chaos(ctx context.Context) {
	never := make(<-chan time.Time)
	timerOrNever := func(mean time.Duration, enabled bool) <-chan time.Time {
		if !enabled || mean <= 0 {
			return never
		}
		return time.After(expo(mean))
	}
	kill := timerOrNever(r.c.killEvery, true)
	pause := timerOrNever(r.c.pauseEvery, true)
	toxic := timerOrNever(r.c.toxicEvery, r.c.toxics)
	progress := time.NewTicker(time.Minute)
	defer progress.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-kill:
			r.killRandom(ctx)
			kill = timerOrNever(r.c.killEvery, true)
		case <-pause:
			r.pausePostgres(ctx)
			pause = timerOrNever(r.c.pauseEvery, true)
		case <-toxic:
			r.randomToxic(ctx)
			toxic = timerOrNever(r.c.toxicEvery, true)
		case <-progress.C:
			r.progress(ctx)
		}
	}
}

func (r *runner) killRandom(ctx context.Context) {
	targets := []string{r.container("loan-worker", 1)}
	for i := 1; i <= r.c.replicas; i++ { // with Envoy in front, a replica kill is survivable mid-RPC
		targets = append(targets, r.container("dfserver", i))
	}
	for i := 1; i <= r.c.workers; i++ {
		targets = append(targets, r.container("worker", i))
	}
	target := targets[rand.IntN(len(targets))]
	if err := docker(ctx, "kill", "-s", "KILL", target); err != nil {
		if ctx.Err() != nil {
			return
		}
		// E.g. it was exiting at a failpoint at that instant. Docker may now
		// treat it as manually stopped and skip its restart policy, so the
		// restart below must happen anyway (gate run 2 lost dfserver for 6 min).
		log.Printf("chaos: kill %s: %v", target, err)
	} else {
		r.note("kill", target)
	}
	down := time.Duration(rand.Int64N(int64(5 * time.Second)))
	r.wg.Add(1)
	time.AfterFunc(down, func() {
		defer r.wg.Done()
		if err := docker(context.Background(), "start", target); err != nil {
			log.Printf("chaos: restart %s: %v", target, err)
			return
		}
		r.note("start", target)
	})
}

func (r *runner) pausePostgres(ctx context.Context) {
	pg := r.container("postgres", 1)
	if err := docker(ctx, "pause", pg); err != nil {
		log.Printf("chaos: pause: %v", err)
		return
	}
	r.note("pause", pg)
	select {
	case <-ctx.Done():
	case <-time.After(r.c.pauseFor):
	}
	if err := docker(context.Background(), "unpause", pg); err != nil {
		log.Printf("chaos: unpause: %v", err)
		return
	}
	r.note("unpause", pg)
}

type toxic struct {
	Name       string         `json:"name"`
	Type       string         `json:"type"`
	Stream     string         `json:"stream"`
	Toxicity   float64        `json:"toxicity"`
	Attributes map[string]int `json:"attributes"`
}

// randomToxic adds one Toxiproxy fault on the server→Postgres or
// worker→server link and removes it after a while.
func (r *runner) randomToxic(ctx context.Context) {
	proxy := []string{"postgres", "dfserver"}[rand.IntN(2)]
	var (
		t   toxic
		dur time.Duration
	)
	if rand.IntN(2) == 0 {
		t = toxic{Name: "chaos_latency", Type: "latency", Stream: "downstream", Toxicity: 1,
			Attributes: map[string]int{"latency": 100 + rand.IntN(400), "jitter": 100}}
		dur = 10*time.Second + time.Duration(rand.Int64N(int64(20*time.Second)))
	} else {
		// Every connection through the proxy is reset (RST) while it is active.
		t = toxic{Name: "chaos_reset", Type: "reset_peer", Stream: "downstream", Toxicity: 1,
			Attributes: map[string]int{"timeout": rand.IntN(500)}}
		dur = time.Second + time.Duration(rand.Int64N(int64(3*time.Second)))
	}
	r.mu.Lock()
	r.toxics++
	t.Name = fmt.Sprintf("%s_%d", t.Name, r.toxics) // faults may overlap
	r.mu.Unlock()
	b, _ := json.Marshal(t)
	if err := r.toxiproxyDo(ctx, http.MethodPost, "/proxies/"+proxy+"/toxics", b); err != nil {
		log.Printf("chaos: add toxic: %v", err)
		return
	}
	r.note(t.Type, fmt.Sprintf("%s for %v %v", proxy, dur.Round(time.Second), t.Attributes))
	r.wg.Add(1)
	time.AfterFunc(dur, func() {
		defer r.wg.Done()
		if err := r.toxiproxyDo(context.Background(), http.MethodDelete, "/proxies/"+proxy+"/toxics/"+t.Name, nil); err != nil {
			log.Printf("chaos: remove toxic: %v", err)
			return
		}
		r.note("heal", proxy)
	})
}

func (r *runner) toxiproxyDo(ctx context.Context, method, path string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, method, r.c.toxiproxy+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("toxiproxy %s %s: HTTP %d: %s", method, path, resp.StatusCode, msg)
	}
	return nil
}

// heal waits for scheduled restarts and toxic removals, then makes sure
// everything is up and clean before the grace period starts.
func (r *runner) heal(ctx context.Context) {
	r.wg.Wait()
	_ = docker(ctx, "unpause", r.container("postgres", 1)) // no-op error if not paused
	if err := r.toxiproxyDo(ctx, http.MethodPost, "/reset", nil); err != nil { // drop all toxics
		log.Printf("chaos: toxiproxy reset: %v", err)
	}
	// The grace period is calm: recreate dfserver without failpoints, or it
	// keeps crashing itself while it drains the backlog.
	if err := r.composeEnv(ctx, []string{"DF_FAILPOINTS="}, append([]string{"up", "-d", "--no-build"}, r.scaleArgs()...)...); err != nil {
		log.Printf("chaos: heal: %v", err)
	}
	if err := waitHTTP(ctx, r.c.address+"/readyz", 2*time.Minute); err != nil {
		log.Printf("chaos: heal: %v", err)
	}
}

func connect(ctx context.Context, url string) (*pgx.Conn, error) {
	var lastErr error
	for range 60 {
		conn, err := pgx.Connect(ctx, url)
		if err == nil {
			return conn, nil
		}
		lastErr = err
		time.Sleep(time.Second)
	}
	return nil, fmt.Errorf("connect %s: %w", url, lastErr)
}

// drain waits (up to the grace period) until no run of this chaos run is
// still RUNNING. Verify runs either way: invariant 2 reports stragglers.
func (r *runner) drain(ctx context.Context, conn *pgx.Conn) time.Duration {
	start := time.Now()
	deadline := start.Add(r.c.grace)
	for time.Now().Before(deadline) {
		var n int
		err := conn.QueryRow(ctx, `SELECT count(*) FROM workflow_executions WHERE workflow_id LIKE $1 AND status = 'RUNNING'`,
			r.prefix+"%").Scan(&n)
		if err == nil && n == 0 {
			log.Printf("chaos: drained in %v", time.Since(start).Round(time.Second))
			return time.Since(start)
		}
		if err != nil {
			log.Printf("chaos: drain: %v", err)
		}
		select {
		case <-ctx.Done():
			return time.Since(start)
		case <-time.After(2 * time.Second):
		}
	}
	log.Printf("chaos: grace period %v ended with runs still RUNNING", r.c.grace)
	return time.Since(start)
}

func (r *runner) progress(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, r.c.dbURL)
	if err != nil {
		log.Printf("chaos: progress: %v", err)
		return
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var running, closed int
	err = conn.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status = 'RUNNING'), count(*) FILTER (WHERE status <> 'RUNNING')
		FROM workflow_executions WHERE workflow_id LIKE $1`, r.prefix+"%").Scan(&running, &closed)
	if err == nil {
		log.Printf("chaos: progress: %d closed, %d running", closed, running)
	}
}

func (r *runner) summary() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	m := map[string]int{}
	for _, e := range r.events {
		switch e.Action {
		case "kill":
			m["kill "+strings.TrimPrefix(e.Target, r.c.project+"-")]++
		case "pause", "latency", "reset_peer":
			m[e.Action]++
		}
	}
	return m
}

// restartCounts counts dfserver's self-inflicted crashes: the "failpoint …
// exiting" lines in its log. (Docker's RestartCount is useless here: a manual
// `docker start` after one of our kills resets it.) Read it before healing,
// which recreates the container and its log.
func (r *runner) restartCounts(ctx context.Context) map[string]string {
	out := map[string]string{}
	for i := 1; i <= r.c.replicas; i++ {
		c := r.container("dfserver", i)
		b, err := exec.CommandContext(ctx, "docker", "logs", c).CombinedOutput()
		if err != nil {
			out[c] = "?"
			continue
		}
		out[strings.TrimPrefix(c, r.c.project+"-")] = strconv.Itoa(strings.Count(string(b), ": exiting")) // "failpoint <name>: exiting"
	}
	return out
}

func (r *runner) saveLogs(ctx context.Context) {
	f, err := os.Create(filepath.Join(r.dir, "compose.log"))
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	cmd := exec.CommandContext(ctx, "docker", append(r.composeBase(), "logs", "--no-color", "--timestamps")...)
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Run(); err != nil && !errors.Is(err, context.Canceled) {
		log.Printf("chaos: save logs: %v", err)
	}
	log.Printf("chaos: logs saved to %s", f.Name())
}
