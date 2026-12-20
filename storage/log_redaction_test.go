package storage

import (
	"strings"
	"testing"
)

// TestRedactAuthorizationValues checks credentials formatted as HTTP headers and error context.
func TestRedactAuthorizationValues(t *testing.T) {
	for _, line := range []string{
		"Authorization: Bearer fixture-key",
		"authorization = Basic fixture-key",
		"Proxy-Authorization: Digest username=fixture-key, response=fixture-key",
		"request failed: authorization: Bearer\tfixture-key",
		"Authorization=fixture-key",
		"Bearer fixture-key",
	} {
		got := RedactLog(line + "\r\nretry scheduled")
		if strings.Contains(got, "fixture-key") || !strings.Contains(got, "retry scheduled") {
			t.Errorf("unredacted credential or missing subsequent line in %q", got)
		}
	}
}
