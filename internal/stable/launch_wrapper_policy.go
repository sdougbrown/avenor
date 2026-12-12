package stable

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"unicode"

	"github.com/sdougbrown/avenor/internal/runtime"
)

// LaunchWrapperPolicyFile is the on-disk JSON schema for the MCP launch
// wrapper allowlist:
//
//	{"allowed_argv": [["/usr/bin/nice", "-n", "5"]]}
type LaunchWrapperPolicyFile struct {
	AllowedArgv    [][]string           `json:"allowed_argv,omitempty"`
	LaunchWrappers []NamedLaunchWrapper `json:"launch_wrappers,omitempty"`
}

type NamedLaunchWrapper struct {
	ID          string   `json:"id"`
	Description string   `json:"description"`
	Argv        []string `json:"argv"`
}

// MCPLaunchWrapperPolicy keeps the raw argv allowlist separate from wrappers
// that can only be selected by ID.
type MCPLaunchWrapperPolicy struct {
	AllowedArgv    [][]string
	LaunchWrappers []NamedLaunchWrapper
}

var launchWrapperIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

// LoadMCPLaunchWrapperPolicy reads and validates the operator's policy.
func LoadMCPLaunchWrapperPolicy(path string) (*MCPLaunchWrapperPolicy, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var file LaunchWrapperPolicyFile
	if err := dec.Decode(&file); err != nil {
		return nil, err
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		return nil, errors.New("trailing data after JSON object")
	}
	if len(file.AllowedArgv) == 0 && len(file.LaunchWrappers) == 0 {
		return nil, errors.New("allowed_argv or launch_wrappers must contain at least one entry")
	}
	for i, entry := range file.AllowedArgv {
		if err := validatePolicyArgv(fmt.Sprintf("allowed_argv entry %d", i), entry); err != nil {
			return nil, err
		}
	}
	seen := make(map[string]bool, len(file.LaunchWrappers))
	for i, entry := range file.LaunchWrappers {
		if !launchWrapperIDPattern.MatchString(entry.ID) {
			return nil, fmt.Errorf("launch_wrappers entry %d id must start with a letter or digit and contain only letters, digits, hyphens and underscores", i)
		}
		if seen[entry.ID] {
			return nil, fmt.Errorf("launch_wrappers: duplicate id %q", entry.ID)
		}
		seen[entry.ID] = true
		if strings.TrimSpace(entry.Description) == "" || strings.ContainsFunc(entry.Description, unicode.IsControl) {
			return nil, fmt.Errorf("launch wrapper %q description must be non-blank and contain no control characters", entry.ID)
		}
		if err := validatePolicyArgv(fmt.Sprintf("launch wrapper %q argv", entry.ID), entry.Argv); err != nil {
			return nil, err
		}
	}
	return &MCPLaunchWrapperPolicy{AllowedArgv: file.AllowedArgv, LaunchWrappers: file.LaunchWrappers}, nil
}

func validatePolicyArgv(field string, argv []string) error {
	if len(argv) == 0 {
		return fmt.Errorf("%s is empty", field)
	}
	if !filepath.IsAbs(argv[0]) {
		return fmt.Errorf("%s executable must be an absolute path: %q", field, argv[0])
	}
	for i, element := range argv {
		if element == "" {
			return fmt.Errorf("%s element %d is empty", field, i)
		}
		if strings.ContainsRune(element, '\x00') {
			return fmt.Errorf("%s element %d contains a NUL byte", field, i)
		}
	}
	return nil
}

func (p *MCPLaunchWrapperPolicy) namedArgv(id string) ([]string, error) {
	if p != nil {
		for _, entry := range p.LaunchWrappers {
			if entry.ID == id {
				if err := validatePolicyArgv(fmt.Sprintf("launch wrapper %q argv", id), entry.Argv); err != nil {
					return nil, err
				}
				return slices.Clone(entry.Argv), nil
			}
		}
	}
	return nil, fmt.Errorf("launch_wrapper_id: unknown id %q on this supervisor", id)
}

func (p *MCPLaunchWrapperPolicy) launchWrapperChoices() []runtime.LaunchWrapperChoice {
	if p == nil || len(p.LaunchWrappers) == 0 {
		return nil
	}
	choices := make([]runtime.LaunchWrapperChoice, 0, len(p.LaunchWrappers))
	for _, entry := range p.LaunchWrappers {
		choices = append(choices, runtime.LaunchWrapperChoice{ID: entry.ID, Description: entry.Description})
	}
	return choices
}

// mcpLaunchWrapperAllowed reports whether wrapper exactly matches one
// allowlist entry.
func mcpLaunchWrapperAllowed(policy *MCPLaunchWrapperPolicy, wrapper []string) bool {
	if policy == nil || len(wrapper) == 0 {
		return false
	}
	for _, allowed := range policy.AllowedArgv {
		if slices.Equal(allowed, wrapper) {
			return true
		}
	}
	return false
}
