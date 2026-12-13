package permission

import "strings"

// Summary extracts a single-line human-readable summary from a permission
// request map, preferring explicit prose fields before falling back to tool or
// command identifiers.
func Summary(perm map[string]any) string {
	for _, key := range []string{"summary", "question", "description", "message", "tool", "command"} {
		if value, ok := perm[key].(string); ok {
			if normalized := strings.Join(strings.Fields(value), " "); normalized != "" {
				return normalized
			}
		}
	}
	return "permission requested"
}
