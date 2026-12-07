package netguard

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSSRFURLValidationAndRedirectBlocking(t *testing.T) {
	blocked := []string{
		"http://127.0.0.1:8080/hook",
		"http://localhost:3306/",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.1/internal",
		"http://192.168.1.5/admin",
		"http://[::1]:6379/",
		"ftp://example.com/file",
	}
	for _, u := range blocked {
		require.Error(t, ValidateTargetURL(u, false), "URL %s must be blocked", u)
	}
	require.NoError(t, ValidateTargetURL("https://webhooks.example.com/events", false))
	require.NoError(t, ValidateTargetURL("http://127.0.0.1:8099/webhook", true))

	// Redirect to internal target is blocked by NoRedirect policy.
	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data/", http.StatusFound)
	}))
	defer redirectSrv.Close()

	cli := &http.Client{CheckRedirect: NoRedirect}
	_, err := cli.Get(redirectSrv.URL)
	require.ErrorIs(t, err, ErrRedirectBlocked)
}
