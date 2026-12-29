// Command fixturecmd is the cross-platform child used by stable's workflow
// adapter and completion-command tests. Adapters receive a JSON config path as
// their first argument; completion checks select their behavior from the name
// the test copied the binary to (`check-<mode>`).
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type adapterConfig struct {
	Fixture         string `json:"fixture,omitempty"`
	Result          string `json:"result,omitempty"`
	Revision        string `json:"revision,omitempty"`
	Head            string `json:"head,omitempty"`
	ResultOnHead    string `json:"result_on_head,omitempty"`
	ResultOtherwise string `json:"result_otherwise,omitempty"`
	Flag            string `json:"flag,omitempty"`
	ResultBefore    string `json:"result_before,omitempty"`
	ResultAfter     string `json:"result_after,omitempty"`
}

type adapterSubject struct {
	Type        string `json:"type"`
	Repository  string `json:"repository"`
	PullRequest int    `json:"pull_request"`
	Revision    string `json:"revision"`
}

type adapterResult struct {
	Version      int            `json:"version"`
	Result       string         `json:"result"`
	Subject      adapterSubject `json:"subject"`
	ObservedAt   string         `json:"observed_at"`
	Summary      string         `json:"summary"`
	RetryAfterMS *int64         `json:"retry_after_ms,omitempty"`
}

type pollInput struct {
	repository string
	pull       int
	headSHA    string
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "--sleep" {
		time.Sleep(30 * time.Second)
		return
	}
	base := strings.TrimSuffix(filepath.Base(os.Args[0]), filepath.Ext(os.Args[0]))
	if strings.HasPrefix(base, "check-") {
		runCheck(strings.TrimPrefix(base, "check-"))
		return
	}
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "fixturecmd: missing adapter config path")
		os.Exit(1)
	}
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		fmt.Fprintf(os.Stderr, "fixturecmd: read config: %v\n", err)
		os.Exit(1)
	}
	var cfg adapterConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		fmt.Fprintf(os.Stderr, "fixturecmd: decode config: %v\n", err)
		os.Exit(1)
	}
	runAdapter(cfg)
}

func runCheck(mode string) {
	switch mode {
	case "marker":
		if _, err := os.Stat("marker.txt"); err != nil {
			fmt.Fprint(os.Stderr, "marker.txt is missing\n")
			os.Exit(4)
		}
		fmt.Print("{\"state\":\"ready\"}\n")
	case "unmet":
		fmt.Fprint(os.Stderr, "the external state is not ready\n")
		os.Exit(9)
	case "secret":
		fmt.Fprint(os.Stderr, "checked with token=s3cr3t-check-token\n")
		os.Exit(4)
	case "cancel":
		if err := os.WriteFile("check.pid", []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "fixturecmd: write pid: %v\n", err)
			os.Exit(1)
		}
		fmt.Print("checking\n")
		time.Sleep(60 * time.Second)
	case "ready":
		fmt.Print("{\"state\":\"ready\"}\n")
	default:
		fmt.Fprintf(os.Stderr, "fixturecmd: unknown check mode %q\n", mode)
		os.Exit(1)
	}
}

func runAdapter(cfg adapterConfig) {
	stdin, err := io.ReadAll(os.Stdin)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fixturecmd: read stdin: %v\n", err)
		os.Exit(1)
	}
	input := parseInput(stdin)
	fixed := adapterSubject{Type: "pull_request", Repository: "sdougbrown/avenor", PullRequest: 143, Revision: "cc793f7"}
	fromInput := adapterSubject{Type: "pull_request", Repository: input.repository, PullRequest: input.pull, Revision: input.headSHA}
	var out *adapterResult

	switch cfg.Fixture {
	case "passed":
		out = &adapterResult{Version: 1, Result: "passed", Subject: fixed, ObservedAt: "2026-01-01T00:00:00Z", Summary: "approved"}
	case "pending":
		retry := int64(45000)
		out = &adapterResult{Version: 1, Result: "pending", Subject: fixed, ObservedAt: "2026-01-01T00:00:00Z", Summary: "review in progress", RetryAfterMS: &retry}
	case "changes-requested":
		out = &adapterResult{Version: 1, Result: "changes_requested", Subject: fixed, ObservedAt: "2026-01-01T00:00:00Z", Summary: "changes requested by reviewer"}
	case "empty-commented":
		out = &adapterResult{Version: 1, Result: "pending", Subject: fixed, ObservedAt: "2026-01-01T00:00:00Z", Summary: ""}
	case "silent":
		return
	case "echo-input":
		if err := os.WriteFile("input.json", stdin, 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "fixturecmd: write input.json: %v\n", err)
			os.Exit(1)
		}
		out = &adapterResult{Version: 1, Result: "pending", Subject: fromInput, ObservedAt: "2026-01-01T00:00:00Z", Summary: string(stdin)}
	case "hang":
		if err := os.WriteFile("child.pid", []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "fixturecmd: write child.pid: %v\n", err)
			os.Exit(1)
		}
		time.Sleep(60 * time.Second)
		return
	default:
		subject := fromInput
		revision := input.headSHA
		result := cfg.Result
		switch {
		case cfg.Flag != "":
			result = cfg.ResultBefore
			if _, err := os.Stat(cfg.Flag); err == nil {
				result = cfg.ResultAfter
			}
		case cfg.Head != "":
			if input.headSHA == cfg.Head {
				result = cfg.ResultOnHead
			} else {
				result = cfg.ResultOtherwise
			}
		}
		if cfg.Revision != "" {
			revision = cfg.Revision
		}
		subject.Revision = revision
		out = &adapterResult{Version: 1, Result: result, Subject: subject, ObservedAt: "2026-01-01T00:00:00Z", Summary: "fixture"}
	}
	data, err := json.Marshal(out)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fixturecmd: marshal result: %v\n", err)
		os.Exit(1)
	}
	if _, err := os.Stdout.Write(data); err != nil {
		fmt.Fprintf(os.Stderr, "fixturecmd: write stdout: %v\n", err)
		os.Exit(1)
	}
}

func parseInput(stdin []byte) pollInput {
	dec := json.NewDecoder(bytes.NewReader(stdin))
	dec.UseNumber()
	var envelope map[string]any
	if err := dec.Decode(&envelope); err != nil {
		return pollInput{}
	}
	input, _ := envelope["input"].(map[string]any)
	if input == nil {
		return pollInput{}
	}
	out := pollInput{}
	out.repository, _ = input["repository"].(string)
	out.headSHA, _ = input["head_sha"].(string)
	switch value := input["pull_number"].(type) {
	case json.Number:
		if n, err := strconv.Atoi(value.String()); err == nil {
			out.pull = n
		}
	case string:
		if n, err := strconv.Atoi(value); err == nil {
			out.pull = n
		}
	case float64:
		out.pull = int(value)
	}
	return out
}
