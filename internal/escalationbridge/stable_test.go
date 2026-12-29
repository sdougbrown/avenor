package escalationbridge

import (
	"encoding/json"
	"os/exec"
	"strings"
	"testing"
)

func TestStableStringifyMatchesTypeScriptVectors(t *testing.T) {
	tricky := map[string]any{
		"s":    "quote \" back\\slash \n newline \t tab é ünïcode 😀 slash/kept",
		"n":    123,
		"f":    1.5,
		"b":    true,
		"z":    nil,
		"list": []any{3, 1, map[string]any{"y": 2, "x": 1}},
		"nested": map[string]any{
			"b": map[string]any{"a": []any{1, "two"}},
			"a": "v",
		},
	}
	want := `{"b": true, "f": 1.5, "list": [3, 1, {"x": 1, "y": 2}], "n": 123, "nested": {"a": "v", "b": {"a": [1, "two"]}}, "s": "quote \" back\\slash \n newline \t tab \u00e9 \u00fcn\u00efcode \ud83d\ude00 slash/kept", "z": null}`
	got, err := StableStringify(tricky)
	if err != nil {
		t.Fatalf("StableStringify: %v", err)
	}
	if got != want {
		t.Fatalf("StableStringify =\n%s\nwant:\n%s", got, want)
	}

	astral := map[string]any{
		"😀":      "astral-smiley",
		"\uffff": "bmp-max",
		"a":      "ascii",
	}
	got, err = StableStringify(astral)
	if err != nil {
		t.Fatalf("StableStringify(astral): %v", err)
	}
	if want := `{"a": "ascii", "\uffff": "bmp-max", "\ud83d\ude00": "astral-smiley"}`; got != want {
		t.Fatalf("StableStringify(astral) = %s, want %s", got, want)
	}

	ctrl := map[string]any{"s": "cr\r bs\b ff\f"}
	got, err = StableStringify(ctrl)
	if err != nil {
		t.Fatalf("StableStringify(ctrl): %v", err)
	}
	if want := `{"s": "cr\r bs\b ff\f"}`; got != want {
		t.Fatalf("StableStringify(ctrl) = %s, want %s", got, want)
	}
}

const richDecisionJSON = `{
  "decision": "satisfy",
  "actor": "austin@slack",
  "reason": "Approved <diff> & notes\u0001\u001f\nline2\t\"quoted\"",
  "evidence": "https://slack.example/archives/C1/p2?a=1&b=2",
  "outcome": "authorized",
  "n": 123,
  "big": 9007199254740993,
  "neg": -7,
  "f": 1.5,
  "f2": 123.0,
  "exp": 1e-05,
  "z": null,
  "b": false,
  "nested": {"b": {"é": ["two", 2, true], "a": "v"}, "a": [3, 1, {"y": 2, "x": 1}]},
  "unicode": "é ünïcode 😀 🎉",
  "keys": {"a": "ascii", "\uffff": "bmp-max", "😀": "astral-smiley", "é": "e-acute"}
}`

// richDecisionStable is Python's json.dumps(json.loads(richDecisionJSON), sort_keys=True).
const richDecisionStable = `{"actor": "austin@slack", "b": false, "big": 9007199254740993, "decision": "satisfy", "evidence": "https://slack.example/archives/C1/p2?a=1&b=2", "exp": 1e-05, "f": 1.5, "f2": 123.0, "keys": {"a": "ascii", "\u00e9": "e-acute", "\uffff": "bmp-max", "\ud83d\ude00": "astral-smiley"}, "n": 123, "neg": -7, "nested": {"a": [3, 1, {"x": 1, "y": 2}], "b": {"a": "v", "\u00e9": ["two", 2, true]}}, "outcome": "authorized", "reason": "Approved <diff> & notes\u0001\u001f\nline2\t\"quoted\"", "unicode": "\u00e9 \u00fcn\u00efcode \ud83d\ude00 \ud83c\udf89", "z": null}`

func TestStableStringifyRichCrossLanguageVector(t *testing.T) {
	decision, err := decodeJSONObject([]byte(richDecisionJSON))
	if err != nil {
		t.Fatalf("decode rich decision: %v", err)
	}
	got, err := StableStringify(decision)
	if err != nil {
		t.Fatalf("StableStringify: %v", err)
	}
	if got != richDecisionStable {
		t.Fatalf("rich StableStringify =\n%s\nwant:\n%s", got, richDecisionStable)
	}
	hash, err := DecisionResponseHash(decision)
	if err != nil {
		t.Fatalf("DecisionResponseHash: %v", err)
	}
	if hash != "83bf61a9f15801215cc6e12370e84b7b" {
		t.Fatalf("rich hash = %s, want 83bf61a9f15801215cc6e12370e84b7b", hash)
	}
}

func TestDecisionResponseHashTypeScriptVectors(t *testing.T) {
	decision := map[string]any{
		"decision": "satisfy",
		"actor":    "austin",
		"reason":   "Diff reviewed; approved",
		"evidence": "https://slack.com/archives/C123/p1650",
		"subject": map[string]any{
			"type":         "pull_request",
			"repository":   "org/repo",
			"pull_request": 123,
			"revision":     "abc123",
		},
	}
	cases := []struct {
		name     string
		decision any
		want     string
	}{
		{"full decision", decision, "da537894c0390034cbe7ab5db09bf2e9"},
		{"simple", map[string]any{"decision": "satisfy", "actor": "a", "reason": "r"}, "a5568cba2a39448ec7248a00ecf651a6"},
		{"astral", map[string]any{"😀": "astral-smiley", "\uffff": "bmp-max", "a": "ascii"}, "d7a6dc6f1aa79212982977d5114d5c8e"},
		{"control chars", map[string]any{"s": "cr\r bs\b ff\f"}, "25bc9793241f60dbc71025ae11ae5e01"},
	}
	for _, tc := range cases {
		got, err := DecisionResponseHash(tc.decision)
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if got != tc.want {
			t.Errorf("%s = %s, want %s", tc.name, got, tc.want)
		}
		if len(got) != 32 || strings.ToLower(got) != got {
			t.Errorf("%s hash %q is not 32 lowercase hex chars", tc.name, got)
		}
	}

	third, err := DecisionResponseHash(map[string]any{
		"decision": "satisfy",
		"actor":    "austin",
		"reason":   "declined after review",
		"evidence": "https://slack.com/archives/C123/p1650",
		"subject": map[string]any{
			"type":         "pull_request",
			"repository":   "org/repo",
			"pull_request": 123,
			"revision":     "abc123",
		},
	})
	if err != nil {
		t.Fatalf("third hash: %v", err)
	}
	if third != "0a6cb8478c16d02dfd71219c1d6b4980" {
		t.Fatalf("third hash = %s, want 0a6cb8478c16d02dfd71219c1d6b4980", third)
	}
}

func TestStableStringifyNumericFormatting(t *testing.T) {
	value := map[string]any{
		"float":  1.5,
		"whole":  123.0,
		"small":  1e-5,
		"large":  1e20,
		"number": json.Number("9007199254740993"),
	}
	got, err := StableStringify(value)
	if err != nil {
		t.Fatalf("StableStringify: %v", err)
	}
	want := `{"float": 1.5, "large": 1e+20, "number": 9007199254740993, "small": 1e-05, "whole": 123.0}`
	if got != want {
		t.Fatalf("StableStringify(numeric) = %s, want %s", got, want)
	}
}

const numericEdgeJSON = `{"a": 1.00, "b": 1e3, "c": -0, "d": -0.0, "e": 9007199254740993, "f": 123456789012345678901234567890, "g": 1.5, "h": 1e-5, "i": 1e20, "j": 1e16, "k": 123.4500, "l": 0.0001}`

// numericEdgeStable is Python's json.dumps(json.loads(numericEdgeJSON), sort_keys=True).
const numericEdgeStable = `{"a": 1.0, "b": 1000.0, "c": 0, "d": -0.0, "e": 9007199254740993, "f": 123456789012345678901234567890, "g": 1.5, "h": 1e-05, "i": 1e+20, "j": 1e+16, "k": 123.45, "l": 0.0001}`

func TestStableStringifyCanonicalizesJSONNumbers(t *testing.T) {
	cases := []struct {
		token string
		want  string
	}{
		{"1.00", "1.0"},
		{"1e3", "1000.0"},
		{"1E+3", "1000.0"},
		{"-0", "0"},
		{"-0.0", "-0.0"},
		{"-0e0", "-0.0"},
		{"0.0001", "0.0001"},
		{"1e-5", "1e-05"},
		{"1e16", "1e+16"},
		{"123.4500", "123.45"},
		{"1.5", "1.5"},
		{"9007199254740993", "9007199254740993"},
		{"-9007199254740993", "-9007199254740993"},
		{"123456789012345678901234567890", "123456789012345678901234567890"},
		{"-123456789012345678901234567890", "-123456789012345678901234567890"},
	}
	for _, tc := range cases {
		got, err := StableStringify(json.Number(tc.token))
		if err != nil {
			t.Errorf("StableStringify(%s): %v", tc.token, err)
			continue
		}
		if got != tc.want {
			t.Errorf("StableStringify(%s) = %s, want %s", tc.token, got, tc.want)
		}
	}

	decision, err := decodeJSONObject([]byte(numericEdgeJSON))
	if err != nil {
		t.Fatalf("decode numeric edge JSON: %v", err)
	}
	got, err := StableStringify(decision)
	if err != nil {
		t.Fatalf("StableStringify(numeric edge): %v", err)
	}
	if got != numericEdgeStable {
		t.Fatalf("numeric edge StableStringify =\n%s\nwant:\n%s", got, numericEdgeStable)
	}
	hash, err := DecisionResponseHash(decision)
	if err != nil {
		t.Fatalf("DecisionResponseHash(numeric edge): %v", err)
	}
	if hash != "6bdca696baa6169a006af2bb523ae04f" {
		t.Fatalf("numeric edge hash = %s, want 6bdca696baa6169a006af2bb523ae04f", hash)
	}
}

func TestStableStringifyNumericCanonicalizationMatchesPython(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not available")
	}
	script := `import hashlib, json, sys
obj = json.load(sys.stdin)
stable = json.dumps(obj, sort_keys=True)
print(stable)
print(hashlib.sha256(stable.encode()).hexdigest()[:32])
`
	cmd := exec.Command(python, "-c", script)
	cmd.Stdin = strings.NewReader(numericEdgeJSON)
	output, err := cmd.Output()
	if err != nil {
		t.Fatalf("python3: %v", err)
	}
	lines := strings.SplitN(strings.TrimRight(string(output), "\n"), "\n", 2)
	if len(lines) != 2 {
		t.Fatalf("unexpected python output: %q", output)
	}
	decision, err := decodeJSONObject([]byte(numericEdgeJSON))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	gotStable, err := StableStringify(decision)
	if err != nil {
		t.Fatalf("StableStringify: %v", err)
	}
	gotHash, err := DecisionResponseHash(decision)
	if err != nil {
		t.Fatalf("DecisionResponseHash: %v", err)
	}
	if gotStable != lines[0] {
		t.Fatalf("StableStringify differs from Python\n got: %s\nwant: %s", gotStable, lines[0])
	}
	if gotHash != lines[1] {
		t.Fatalf("DecisionResponseHash = %s, Python = %s", gotHash, lines[1])
	}
}

func TestStableStringifyRejectsUnsupported(t *testing.T) {
	if _, err := StableStringify(struct{ X int }{X: 1}); err == nil {
		t.Fatal("StableStringify(struct) succeeded, want error")
	}
	if _, err := StableStringify(json.Number("not-a-number")); err == nil {
		t.Fatal("StableStringify(bad Number) succeeded, want error")
	}
}

// TestStableStringifyMatchesPythonHash cross-checks the rich decision vector
// against the local Python reference when python3 is installed.
func TestStableStringifyMatchesPythonHash(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not available")
	}
	script := `import hashlib, json, sys
obj = json.load(sys.stdin)
stable = json.dumps(obj, sort_keys=True)
print(stable)
print(hashlib.sha256(stable.encode()).hexdigest()[:32])
`
	cmd := exec.Command(python, "-c", script)
	cmd.Stdin = strings.NewReader(richDecisionJSON)
	output, err := cmd.Output()
	if err != nil {
		t.Fatalf("python3: %v", err)
	}
	lines := strings.SplitN(strings.TrimRight(string(output), "\n"), "\n", 2)
	if len(lines) != 2 {
		t.Fatalf("unexpected python output: %q", output)
	}
	decision, err := decodeJSONObject([]byte(richDecisionJSON))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	gotStable, err := StableStringify(decision)
	if err != nil {
		t.Fatalf("StableStringify: %v", err)
	}
	gotHash, err := DecisionResponseHash(decision)
	if err != nil {
		t.Fatalf("DecisionResponseHash: %v", err)
	}
	if gotStable != lines[0] {
		t.Fatalf("StableStringify differs from Python\n got: %s\nwant: %s", gotStable, lines[0])
	}
	if gotHash != lines[1] {
		t.Fatalf("DecisionResponseHash = %s, Python = %s", gotHash, lines[1])
	}
}
