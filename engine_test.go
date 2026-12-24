package task

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mvdan.cc/sh/v3/interp"
)

type recordingEngine struct {
	mu       sync.Mutex
	commands []Command
	states   []string
	run      func(Command) error
}

func (r *recordingEngine) Execute(_ context.Context, cmd Command) error {
	r.mu.Lock()
	r.commands = append(r.commands, cmd)
	r.mu.Unlock()
	if r.run != nil {
		return r.run(cmd)
	}
	return nil
}

func (r *recordingEngine) State(name, state, detail string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if state == "waiting" || state == "up-to-date" && detail != "" {
		state += ":" + detail
	}
	r.states = append(r.states, name+" "+state)
}

func taskExecutor(t *testing.T, body string, includes ...string) (*Executor, *recordingEngine) {
	t.Helper()
	e := NewExecutor()
	e.Dir = t.TempDir()
	e.Stdout, e.Stderr = io.Discard, io.Discard
	engine := &recordingEngine{}
	e.Engine = engine
	write := func(name, contents string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(e.Dir, name), []byte("version: '3'\n"+contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("Taskfile.yml", body)
	if len(includes) > 0 {
		write("app.yml", includes[0])
	}
	return e, engine
}

func TestEngineCommandAnnouncements(t *testing.T) {
	e, engine := taskExecutor(t, `tasks:
  deploy:
    label: Deploy
    vars:
      TOKEN: {value: private, secret: true}
    cmds:
      - echo {{.TOKEN}}
      - {cmd: hidden, silent: true}
`)
	if err := e.Setup(); err != nil {
		t.Fatal(err)
	}
	if err := e.Run(t.Context(), &Call{Task: "deploy"}); err != nil {
		t.Fatal(err)
	}
	if len(engine.commands) != 2 || engine.commands[0].Announcement != "task: [Deploy] echo *****" || engine.commands[1].Announcement != "" {
		t.Fatalf("unexpected announcements: %v", engine.commands)
	}
}

func TestEngineCommandErrorPolicy(t *testing.T) {
	e, engine := taskExecutor(t, `tasks:
  cleanup:
    ignore_error: true
    cmds: ['cleanup']
  deploy:
    cmds:
      - task: cleanup
      - cmd: optional
        ignore_error: true
        silent: true
      - required
`)
	if err := e.Setup(); err != nil {
		t.Fatal(err)
	}
	engine.run = func(c Command) error {
		if c.Script == "required" {
			return interp.ExitStatus(15)
		}
		return interp.ExitStatus(13)
	}
	if err := e.Run(t.Context(), &Call{Task: "deploy"}); !errors.Is(err, interp.ExitStatus(15)) {
		t.Fatalf("got %v, want the required command's exit", err)
	}
	cmds := engine.commands
	if len(cmds) != 3 || !cmds[0].IgnoreError || !cmds[1].IgnoreError || cmds[2].IgnoreError {
		t.Fatalf("incorrect error policies: %v", cmds)
	}
}

func TestEngineNestedWaiting(t *testing.T) {
	e, engine := taskExecutor(t, `tasks:
  deploy: {cmds: [{task: build}]}
  build:
    label: Display name
    vars: {TARGET: compile}
    cmds:
      - task: skipped
        if: 'false'
      - task: '{{.TARGET}}'
  skipped: {cmd: unexpected}
  compile: {cmd: compile}
`)
	if err := e.Setup(); err != nil {
		t.Fatal(err)
	}
	engine.run = func(c Command) error {
		if c.Task != "compile" || !slices.Equal(engine.states, []string{"deploy waiting:build", "build waiting:compile"}) {
			t.Errorf("unexpected task or pending parents: %s, %v", c.Task, engine.states)
		}
		return interp.ExitStatus(7)
	}
	if err := e.Run(t.Context(), &Call{Task: "deploy"}); !errors.Is(err, interp.ExitStatus(7)) {
		t.Fatalf("got %v, want nested exit 7", err)
	}
	if !slices.Equal(engine.states, []string{"deploy waiting:build", "build waiting:compile", "compile failed", "build failed", "deploy failed"}) {
		t.Fatalf("nested failure left incorrect parent states: %v", engine.states)
	}
}

func TestEngineUpToDate(t *testing.T) {
	e, engine := taskExecutor(t, `tasks:
  frontend:install:
    sources: [package.json, package-lock.json]
    generates: [vite]
    cmd: install
  cached:
    label: Cached build
    prefix: build
    status: ['true']
    cmd: rebuild
  skipped:
    if: 'false'
    cmd: skipped
`)
	for _, file := range []string{"package.json", "package-lock.json"} {
		if err := os.WriteFile(filepath.Join(e.Dir, file), []byte("{}"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	engine.run = func(Command) error {
		return os.WriteFile(filepath.Join(e.Dir, "vite"), nil, 0600)
	}
	if err := e.Setup(); err != nil {
		t.Fatal(err)
	}
	run := func(name, want string) {
		t.Helper()
		engine.states = nil
		if err := e.Run(t.Context(), &Call{Task: name}); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(engine.states, []string{name + " " + want}) {
			t.Fatalf("%s: got %v, want %s", name, engine.states, want)
		}
	}
	run("frontend:install", "completed")
	run("frontend:install", `up-to-date:task: Task "frontend:install" is up to date`)
	run("skipped", "completed")
	run("cached", `up-to-date:task: Task "Cached build" is up to date`)
	e.OutputStyle.Name = "prefixed"
	run("cached", `up-to-date:task: Task "build" is up to date`)
	e.Silent = true
	run("frontend:install", "up-to-date")
	if len(engine.commands) != 1 || engine.commands[0].Script != "install" {
		t.Fatalf("unexpected commands: %v", engine.commands)
	}
}

func TestReadyIncludedTask(t *testing.T) {
	e, engine := taskExecutor(t, `includes:
  app:
    taskfile: ./app.yml
    vars: {PORT: '8342'}
`, `tasks:
  server:
    label: Display name
    aliases: [start]
    interactive: true
    env: {HCR_TEST_LISTEN: '{{.PORT}}'}
    ready: {http: 'http://localhost:{{.PORT}}/health', interval: 50ms, timeout: 2s, status: 204}
    cmds:
      - prepare
      - serve
      - defer: cleanup
`)
	if err := e.Setup(); err != nil {
		t.Fatal(err)
	}
	list, err := e.GetTaskList()
	if err != nil || len(list) != 1 || list[0].Ready == nil || list[0].Ready.HTTP != "http://localhost:8342/health" {
		t.Fatalf("list: %+v, %v", list, err)
	}
	if err := e.Run(t.Context(), &Call{Task: "app:start"}); err != nil {
		t.Fatal(err)
	}
	if len(engine.commands) != 3 {
		t.Fatalf("unexpected commands: %d", len(engine.commands))
	}
	for i, script := range []string{"prepare", "serve", "cleanup"} {
		cmd := engine.commands[i]
		if cmd.Script != script || cmd.Task != "app:server" || !cmd.Interactive || cmd.Stdout == nil || cmd.Stderr == nil || !slices.Contains(cmd.Env, "HCR_TEST_LISTEN=8342") {
			t.Errorf("unexpected command %d: %s %q", i, cmd.Task, cmd.Script)
		}
		if cmd.Final != (i == 1) || (cmd.Ready != nil) != cmd.Final {
			t.Errorf("%q: final=%v ready=%+v", script, cmd.Final, cmd.Ready)
		}
	}
	if r := engine.commands[1].Ready; r == nil || r.HTTP != list[0].Ready.HTTP || r.Interval != 50*time.Millisecond || r.Timeout != 2*time.Second || r.Status != 204 {
		t.Errorf("unexpected probe: %+v", r)
	}
	if !slices.Equal(engine.states, []string{"app:server completed"}) {
		t.Fatalf("states: %v", engine.states)
	}
}

func TestReadySharedDependency(t *testing.T) {
	e, engine := taskExecutor(t, `tasks:
  db:
    aliases: [database]
    vars: {PORT: '5432'}
    ready: {tcp: 'localhost:{{.PORT}}'}
    cmd: serve
  first: {deps: [db], cmd: first}
  second: {deps: [database], cmd: second}
  root: {deps: [first, second], cmd: finish}
`)
	e.Concurrency = 1
	if err := e.Setup(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	for range 2 {
		if err := e.Run(ctx, &Call{Task: "root"}); err != nil {
			t.Fatal(err)
		}
		cmds := engine.commands
		if len(cmds) != 4 || cmds[0].Ready == nil || cmds[0].Ready.TCP != "localhost:5432" || cmds[3].Script != "finish" {
			t.Fatalf("unexpected graph: %d commands, states %v", len(cmds), engine.states)
		}
		if len(engine.states) == 0 || engine.states[0] != "root waiting:first, second" || engine.states[len(engine.states)-1] != "root completed" {
			t.Fatalf("states: %v", engine.states)
		}
		engine.commands, engine.states = nil, nil
	}
}

func TestReadyTemplates(t *testing.T) {
	e, engine := taskExecutor(t, `vars: {SERVICE: worker, EMPTY: ''}
tasks:
  command:
    cmd: serve
    ready: {cmd: 'check {{.SERVICE}}'}
  log:
    cmd: serve
    ready: {log: '{{.SERVICE}} online'}
  invalid:
    cmds: [prepare, serve]
    ready: {cmd: '{{.EMPTY}}'}
`)
	if err := e.Setup(); err != nil {
		t.Fatal(err)
	}
	if err := e.Run(t.Context(), &Call{Task: "command"}, &Call{Task: "log"}); err != nil {
		t.Fatal(err)
	}
	if len(engine.commands) != 2 || engine.commands[0].Ready.Cmd != "check worker" || engine.commands[1].Ready.Log != "worker online" {
		t.Fatal("expected rendered command and log probes")
	}
	if err := e.Run(t.Context(), &Call{Task: "invalid"}); err == nil || len(engine.commands) != 2 {
		t.Fatalf("invalid rendered probe must fail before preparation: %v", err)
	}
}

func TestRunShell(t *testing.T) {
	var stdout, stderr strings.Builder
	cmd := Command{
		Script: `read value; printf '%s:%s' "$NAME" "$value"; printf err >&2; exit 4`,
		Env:    []string{"NAME=worker"},
		Stdout: &stdout,
		Stderr: &stderr,
	}
	err := RunShell(t.Context(), cmd, strings.NewReader("input\n"))
	if !errors.Is(err, interp.ExitStatus(4)) || stdout.String() != "worker:input" || stderr.String() != "err" {
		t.Fatalf("unexpected worker result: %v, stdout=%q stderr=%q", err, stdout.String(), stderr.String())
	}
}

func TestReadyFailureBlocksDependents(t *testing.T) {
	e, engine := taskExecutor(t, `tasks:
  db:
    cmds: [{defer: 'cleanup {{.EXIT_CODE}}'}, prepare, serve]
    ready: {started: true}
  migrate: {deps: [db], cmd: migrate}
`)
	engine.run = func(c Command) error {
		if c.Script == "prepare" {
			return interp.ExitStatus(7)
		}
		return nil
	}
	if err := e.Setup(); err != nil {
		t.Fatal(err)
	}
	if err := e.Run(t.Context(), &Call{Task: "migrate"}); !errors.Is(err, interp.ExitStatus(7)) {
		t.Fatalf("got %v, want exit 7", err)
	}
	if len(engine.commands) != 2 || engine.commands[1].Script != "cleanup 7" || engine.commands[0].Ready != nil {
		t.Fatal("expected only setup and deferred cleanup with the failure exit code")
	}
	if !slices.Equal(engine.states, []string{"migrate waiting:db", "db failed", "migrate blocked"}) {
		t.Fatalf("states: %v", engine.states)
	}
}

func TestReadyCycle(t *testing.T) {
	e, engine := taskExecutor(t, `tasks:
  root: {deps: [a, b]}
  a: {deps: [b], cmd: a, ready: {started: true}}
  b: {deps: [a], cmd: b, run: once}
`)
	if err := e.Setup(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	err := e.Run(ctx, &Call{Task: "root"})
	if err == nil || !strings.Contains(err.Error(), "cyclic dependency") || len(engine.commands) != 0 {
		t.Fatalf("expected a cycle error before execution, got %v", err)
	}
}

func TestEngineCancellation(t *testing.T) {
	e, engine := taskExecutor(t, `tasks:
  app: [prepare, serve]
`)
	if err := e.Setup(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	engine.run = func(Command) error { cancel(); return nil }
	for range 2 {
		if err := e.Run(ctx, &Call{Task: "app"}); !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want cancellation", err)
		}
	}
	if len(engine.commands) != 1 || !slices.Equal(engine.states, []string{"app stopped"}) {
		t.Fatalf("unexpected commands: %d, states %v", len(engine.commands), engine.states)
	}
}

func TestDryListingAndRunDoNotExecuteShell(t *testing.T) {
	e, engine := taskExecutor(t, `dotenv: [.env]
vars: {DYNAMIC: {sh: 'echo dynamic > marker'}}
tasks:
  dep: {cmd: prepare}
  app:
    deps: [{task: dep, if: 'echo dependency > marker'}]
    if: echo condition > marker
    preconditions: ['echo precondition > marker']
    status: ['echo status > marker']
    cmds: [{cmd: serve, if: 'echo command > marker'}]
`)
	e.Dry = true
	if err := e.Setup(); err != nil {
		t.Fatal(err)
	}
	if _, err := e.GetTaskList(); err != nil {
		t.Fatal(err)
	}
	if err := e.Run(t.Context(), &Call{Task: "app"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(e.Dir, "marker")); !errors.Is(err, os.ErrNotExist) || len(engine.commands) > 0 {
		t.Fatal("dry mode executed a shell command")
	}
}
