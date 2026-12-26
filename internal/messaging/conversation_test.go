package messaging

import (
	"slices"
	"testing"
)

func TestParentCannotCrossBrokerOnRunIDCollision(t *testing.T) {
	for _, local := range []bool{true, false} {
		child := Peer{RunID: "rt_2", Source: &ConversationSource{
			Conversation: Conversation{ConversationID: "child"}, Authority: LocalRoute,
			ParentRunID: "rt_1", ParentLocal: local,
		}}
		shadow := Peer{RunID: "rt_1", Source: &ConversationSource{Conversation: Conversation{ConversationID: "other"}}}
		if local {
			shadow.ParentKey = shadow.RunID
		}
		rows := ProjectConversations([]Peer{child, shadow})
		if !rows[0].HasParent || rows[0].ParentConversationID != "" {
			t.Fatalf("parent local=%t: shadow took over the spawn edge: %+v", local, rows)
		}
	}
}

func TestConversationGroupsUnion(t *testing.T) {
	source := func(groups ...string) *ConversationSource {
		return &ConversationSource{Conversation: Conversation{ConversationID: "one", Groups: groups}}
	}
	rows := ProjectConversations([]Peer{{RunID: "a", Source: source("team", "alpha")}, {RunID: "b", Source: source("team", "local:team")}})
	if len(rows) != 1 || !slices.Equal(rows[0].Groups, []string{"alpha", "local:team", "team"}) {
		t.Fatal(rows)
	}
}

func TestPeerRecordsUseFirstAvailableConversationModel(t *testing.T) {
	member := func(id, model string, rank int) Peer {
		return Peer{RunID: id, Source: &ConversationSource{
			Conversation: Conversation{ConversationID: "one", Model: model}, Authority: rank,
		}}
	}
	rows := ProjectConversations([]Peer{
		member("branch", "branch-model", BranchRoute), member("hub", "", HubRoute), member("local", "local-model", LocalRoute),
	})
	records, err := PeerRecords(PeersResult{Conversations: rows}, "", nil)
	if err != nil || len(records) != 1 || records[0].Model != "local-model" || rows[0].Model != "local-model" {
		t.Fatalf("peers = %+v, %v", records, err)
	}
}

func TestPeerRecordsUseFirstAvailableConversationNode(t *testing.T) {
	member := func(id, node string, rank int) Peer {
		return Peer{RunID: id, Source: &ConversationSource{
			Conversation: Conversation{ConversationID: "one", Node: node}, Authority: rank,
		}}
	}
	rows := ProjectConversations([]Peer{
		member("branch", "old", BranchRoute), member("hub", "", HubRoute), member("local", "grace", LocalRoute),
	})
	records, err := PeerRecords(PeersResult{Conversations: rows}, "", nil)
	if err != nil || len(records) != 1 || records[0].Node != "grace" {
		t.Fatalf("peers = %+v, %v", records, err)
	}
}

func TestPeerRecordsUseFirstAvailableConversationRepo(t *testing.T) {
	member := func(id, repo string, rank int) Peer {
		return Peer{RunID: id, Source: &ConversationSource{
			Conversation: Conversation{ConversationID: "one", Repo: repo}, Authority: rank,
		}}
	}
	rows := ProjectConversations([]Peer{
		member("branch", "branch-repo", BranchRoute), member("hub", "", HubRoute), member("local", "avenor", LocalRoute),
	})
	records, err := PeerRecords(PeersResult{Conversations: rows}, "", nil)
	if err != nil || len(records) != 1 || records[0].Repo != "avenor" || rows[0].Repo != "avenor" {
		t.Fatalf("peers = %+v, %v", records, err)
	}
}

func TestConversationPresenceAndActivityDoNotSelectAnInbox(t *testing.T) {
	live, ended := "hub", "branch"
	a := &ConversationSource{Conversation: Conversation{ConversationID: "one", TellTarget: &live, Status: "running", ActivityAt: 1}, Authority: HubRoute}
	b := &ConversationSource{Conversation: Conversation{ConversationID: "one", Status: "ended", ActivityAt: 2, LastSeen: 20}, Authority: BranchRoute}
	for _, rank := range []int{HubRoute, BranchRoute - 1} {
		a.Authority = rank
		rows := ProjectConversations([]Peer{{RunID: ended, Source: b}, {RunID: live, Source: a}})
		if len(rows) != 1 || rows[0].TellTarget == nil || *rows[0].TellTarget != live || rows[0].LastSeen != 20 {
			t.Fatalf("rows: %+v", rows)
		}
	}
}

func TestProjectConversationsKeepsLiveLastMessageTargetWhenHigherAuthorityRouteEnded(t *testing.T) {
	live, ended := "local-live", "hub-ended"
	endedSrc := &ConversationSource{
		Conversation: Conversation{ConversationID: "one", Status: "ended"},
		Authority:    HubRoute,
	}
	liveSrc := &ConversationSource{
		Conversation: Conversation{ConversationID: "one", Status: "running", TellTarget: &live, LastMessageTarget: &live},
		Authority:    LocalRoute,
	}
	rows := ProjectConversations([]Peer{{RunID: ended, Source: endedSrc}, {RunID: live, Source: liveSrc}})
	if len(rows) != 1 {
		t.Fatalf("rows = %+v, want 1", rows)
	}
	if rows[0].TellTarget == nil || *rows[0].TellTarget != live {
		t.Fatalf("TellTarget = %v, want %q", rows[0].TellTarget, live)
	}
	if rows[0].LastMessageTarget == nil || *rows[0].LastMessageTarget != live {
		t.Fatalf("LastMessageTarget = %v, want %q", rows[0].LastMessageTarget, live)
	}
}
