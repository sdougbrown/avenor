package manifest

import "fmt"

// AttachmentInput names how a manifest's entries reach their supervisor: the
// native host whose conversation they serve, or the broker environment that
// carries their credentials, plus whether the registry includes the delegation
// entries.
type AttachmentInput struct {
	BindHost   string `json:"bind_host"`
	BrokerEnv  bool   `json:"broker_env"`
	Delegation bool   `json:"delegation"`
}

// ValidateAttachment checks that an attachment reaches exactly one supervisor
// one way. Bind coordinates and the broker environment are exclusive and one is
// required, and the delegation entries need bind coordinates because a
// broker-env attachment leaves them no supervisor to address.
func ValidateAttachment(input AttachmentInput) error {
	var host *string
	if input.BindHost != "" {
		host = &input.BindHost
	}
	availability := Check(
		ManifestAttachmentFields{
			BindHost:   host,
			BrokerEnv:  input.BrokerEnv,
			Delegation: input.Delegation,
		},
		ManifestAttachmentConditions{},
		ManifestAttachmentFields{},
	)

	for _, supplied := range []struct {
		name   string
		status FieldStatus
	}{
		{name: "bind_host", status: availability.BindHost},
		{name: "delegation", status: availability.Delegation},
	} {
		if supplied.status.Enabled {
			continue
		}
		if supplied.status.Reason == nil {
			return fmt.Errorf("invalid manifest attachment: %s is disabled", supplied.name)
		}
		return fmt.Errorf("invalid manifest attachment: %s", *supplied.status.Reason)
	}

	return nil
}
