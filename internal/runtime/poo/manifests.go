package poo

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/sdougbrown/avenor/internal/appdir"
	"github.com/sdougbrown/avenor/internal/askclaim"
	"github.com/sdougbrown/avenor/internal/durablefile"
	"github.com/sdougbrown/avenor/internal/feed"
	"github.com/sdougbrown/avenor/internal/manifest"
	"github.com/sdougbrown/avenor/internal/runtime"
)

var avenorExecutable = os.Executable
var manifestMaxAge = 7 * 24 * time.Hour
var manifestChtimes = os.Chtimes

type manifestPaths struct{ feeds, registry string }
type manifestContent struct{ feed, registry []byte }

// renderManifests renders the feed and CLI registry one poo launch is given.
// Delegation commands address controlSocket and use runID as the parent of
// nested runs. A leaf child receives only messaging and peer discovery.
func renderManifests(stateHome, brokerURL, runID, controlSocket string, delegation bool, placements ...runtime.Placement) (manifestContent, error) {
	executable, err := avenorExecutable()
	if err != nil {
		return manifestContent{}, fmt.Errorf("avenor executable: %w", err)
	}
	if !filepath.IsAbs(executable) || !filepath.IsAbs(stateHome) {
		return manifestContent{}, fmt.Errorf("avenor executable and state home must be absolute")
	}
	if delegation && controlSocket == "" {
		return manifestContent{}, fmt.Errorf("delegation manifest requires a supervisor control socket")
	}
	asks, err := askclaim.DefaultDir(stateHome, brokerURL, runID)
	if err != nil {
		return manifestContent{}, err
	}
	brokerEnv := map[string]string{
		runtime.EnvBrokerURL:   "env:" + runtime.EnvBrokerURL,
		runtime.EnvBrokerRunID: "env:" + runtime.EnvBrokerRunID,
		runtime.EnvBrokerToken: "env:" + runtime.EnvBrokerToken,
	}
	socketFlag := "--socket=" + controlSocket
	parentRunIDFlag := "--parent-run-id=" + runID
	spec := manifest.Spec{
		FeedCommand:    []string{executable, "feed", "broker", "--lock-dir=" + feed.DefaultLockDir(stateHome), "--asks-dir=" + asks},
		FeedEnv:        brokerEnv,
		MessageCommand: []string{executable, "message", "--asks-dir=" + asks},
		MessageEnv:     brokerEnv,
		PeersCommand:   []string{executable, "peers"},
		GroupCommand:   []string{executable, "group"},
		Delegation:     delegation,
	}
	if delegation {
		spec.Placements = placements
		spec.SpawnCommand = []string{executable, "spawn", socketFlag, parentRunIDFlag, "--backend=poo"}
		spec.StatusCommand = []string{executable, "status", socketFlag, parentRunIDFlag}
		spec.AwaitCommand = []string{executable, "await", socketFlag, "--until=done", "--print-output", "--format=result", "--timeout=35m"}
		spec.ResultCommand = []string{executable, "result", socketFlag, parentRunIDFlag}
		spec.PromptCommand = []string{executable, "prompt", socketFlag, parentRunIDFlag}
		spec.CancelCommand = []string{executable, "cancel", socketFlag, parentRunIDFlag}
		spec.AnswerCommand = []string{executable, "control", socketFlag, "answer-child-permission"}
	}
	feedJSON, registryJSON, err := manifest.Render(spec)
	if err != nil {
		return manifestContent{}, err
	}
	return manifestContent{feedJSON, registryJSON}, nil
}

func publishManifests(stateHome string, content manifestContent) (manifestPaths, error) {
	root := filepath.Join(stateHome, "poo", "manifests")
	h := sha256.New()
	// Length framing makes the two manifest boundaries unambiguous.
	_, _ = fmt.Fprintf(h, "%d:", len(content.feed))
	_, _ = h.Write(content.feed)
	_, _ = h.Write(content.registry)
	dest := filepath.Join(root, fmt.Sprintf("%x", h.Sum(nil)))
	paths := manifestPaths{filepath.Join(dest, "feeds"), filepath.Join(dest, "cli-registry")}
	complete := func() bool {
		for _, f := range []struct {
			path string
			data []byte
		}{{filepath.Join(paths.feeds, "avenor.json"), content.feed}, {filepath.Join(paths.registry, "avenor.json"), content.registry}} {
			got, err := os.ReadFile(f.path)
			if err != nil || !bytes.Equal(got, f.data) {
				return false
			}
		}
		return true
	}
	if complete() {
		now := time.Now()
		if err := manifestChtimes(dest, now, now); err == nil {
			pruneManifests(root, dest)
			return paths, nil
		} else if !os.IsNotExist(err) {
			return manifestPaths{}, err
		}
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return manifestPaths{}, err
	}
	tmp, err := os.MkdirTemp(root, ".publish-")
	if err != nil {
		return manifestPaths{}, err
	}
	defer os.RemoveAll(tmp)
	for _, f := range []struct {
		dir  string
		data []byte
	}{{"feeds", content.feed}, {"cli-registry", content.registry}} {
		dir := filepath.Join(tmp, f.dir)
		if err := os.Mkdir(dir, 0700); err != nil {
			return manifestPaths{}, err
		}
		if err := durablefile.WriteFileAtomic(filepath.Join(dir, "avenor.json"), ".manifest-", f.data, 0600); err != nil {
			return manifestPaths{}, err
		}
	}
	if err := os.Rename(tmp, dest); err != nil {
		if !complete() {
			return manifestPaths{}, fmt.Errorf("publish poo manifests: %w", err)
		}
		now := time.Now()
		if err := manifestChtimes(dest, now, now); err != nil {
			if os.IsNotExist(err) {
				return publishManifests(stateHome, content)
			}
			return manifestPaths{}, err
		}
	}
	pruneManifests(root, dest)
	return paths, nil
}

func pruneManifests(root, current string) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return
	}
	cutoff := time.Now().Add(-manifestMaxAge)
	for _, entry := range entries {
		name := entry.Name()
		if !entry.IsDir() || len(name) != 64 || filepath.Join(root, name) == current {
			continue
		}
		if _, err := hex.DecodeString(name); err != nil {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		if info.ModTime().Before(cutoff) {
			_ = os.RemoveAll(filepath.Join(root, name))
		}
	}
}

func messagingManifests(brokerURL, runID, controlSocket string, delegation bool, placements []runtime.Placement) (manifestPaths, error) {
	stateHome := appdir.StateHome()
	content, err := renderManifests(stateHome, brokerURL, runID, controlSocket, delegation, placements...)
	if err != nil {
		return manifestPaths{}, fmt.Errorf("render poo manifests: %w", err)
	}
	return publishManifests(stateHome, content)
}
