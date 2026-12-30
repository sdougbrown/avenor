package bridge

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"os"

	"github.com/sdougbrown/avenor/internal/brokeradmin"
	"github.com/sdougbrown/avenor/internal/feed"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/supervisor"
	"github.com/sdougbrown/avenor/internal/token"
)

type piOptions struct {
	Mode  string `json:"mode"`
	Child *struct {
		URL   string `json:"broker_url"`
		ID    string `json:"run_id"`
		Token string `json:"broker_token"`
	} `json:"subagent_env"`
	URL     string `json:"top_level_broker_url"`
	Token   string `json:"top_level_node_token"`
	Disable bool   `json:"disable_top_level"`
}

func (s *session) configure(p piOptions, raw json.RawMessage) error {
	s.mode = "host"
	if p.Mode != "" && p.Mode != "auto" && p.Mode != "host" && p.Mode != "child" {
		return errors.New("invalid bridge mode")
	}
	if s.host != "pi" {
		if p.Mode == "child" || p.Child != nil {
			return errors.New("child mode requires pi")
		}
		return s.configureCentral(raw)
	}
	var url string
	if p.Mode == "host" {
		if p.Child != nil {
			return errors.New("host mode does not accept subagent_env")
		}
	} else {
		url = os.Getenv(runtime.EnvBrokerURL)
		id, token := os.Getenv(runtime.EnvBrokerRunID), os.Getenv(runtime.EnvBrokerToken)
		if p.Child != nil {
			url, id, token = p.Child.URL, p.Child.ID, p.Child.Token
		}
		if id != "" || token != "" || p.Child != nil || p.Mode == "child" {
			if url == "" || id == "" || token == "" {
				return errors.New("incomplete broker credentials; provide run ID and token together for child mode")
			}
			base, err := messaging.ParseBrokerURL(url)
			if err != nil || base == "" {
				return errors.New("invalid child broker URL")
			}
			s.child = &messaging.MessageBindResult{BrokerURL: base, RunID: id, RunToken: token}
			s.mode = "child"
			return nil
		}
	}
	if p.Disable || string(raw) == "false" {
		return nil
	}
	var cfg brokeradmin.ClientConfig
	if len(raw) > 0 {
		if json.Unmarshal(raw, &cfg) != nil || cfg.BrokerURL == "" {
			return errors.New("invalid central configuration")
		}
		url = cfg.BrokerURL
	} else if os.Getenv(runtime.EnvRuntimeID) == "" {
		var err error
		cfg, _, err = brokeradmin.LoadClientOptional(brokeradmin.DefaultClientConfigPath())
		if err != nil {
			return errors.New("cannot load central client configuration")
		}
	}
	endpoint := cmp.Or(p.URL, url, cfg.BrokerURL)
	if endpoint == "" {
		return nil
	}
	base, err := messaging.ParseBrokerURL(endpoint)
	if err != nil || base == "" {
		return errors.New("invalid top level broker URL")
	}
	if !brokeradmin.SameBrokerURL(base, cfg.BrokerURL) {
		cfg.NodeToken = ""
	}
	cfg.BrokerURL = base
	envToken := os.Getenv(token.EnvNodeToken)
	if len(raw) > 0 {
		envToken = cmp.Or(cfg.NodeToken, envToken)
	}
	cfg.NodeToken = cmp.Or(p.Token, envToken, cfg.NodeToken)
	s.central = &cfg
	return nil
}

func (s *session) nestedCounts(ctx context.Context, r request) response {
	var p struct {
		ID string `json:"supervisor_id"`
	}
	if len(r.Params) > 0 && json.Unmarshal(r.Params, &p) != nil {
		return r.reject(-32602, "invalid supervisor parameters")
	}
	cl, _, err := s.core.SupervisorClient(ctx, p.ID)
	if err != nil {
		return r.reject(-32603, err.Error())
	}
	var runs []map[string]any
	if l, ok := cl.(interface {
		ListContext(context.Context) ([]map[string]any, error)
	}); ok {
		runs, err = l.ListContext(ctx)
	} else {
		runs, err = cl.List()
	}
	if err != nil {
		return r.reject(-32603, err.Error())
	}
	counts := feed.CountNestedPerRoot(ctx, runs, supervisor.SocketDir, feed.DialNestedSupervisor)
	if ctx.Err() != nil {
		return r.reject(-32603, ctx.Err().Error())
	}
	return r.reply(map[string]any{"counts": counts})
}
