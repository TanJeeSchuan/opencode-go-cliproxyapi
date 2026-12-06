package shared

import (
	"net/http"
	"testing"
	"time"
)

func TestUpstreamHTTPStatusErrorRateLimit(t *testing.T) {
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)

	t.Run("retry-after integer header", func(t *testing.T) {
		hdr := http.Header{"Retry-After": []string{"191565"}}
		body := []byte(`{"type":"error","error":{"type":"GoUsageLimitError","message":"OpenCode Go usage limit reached (monthly, resets in 2d 5h)."},"metadata":{"limitName":"monthly"}}`)
		e := upstreamHTTPStatusErrorAt(http.StatusTooManyRequests, hdr, body, now)
		if !e.CredentialScoped {
			t.Fatal("CredentialScoped = false, want true")
		}
		if e.RetryAfterSeconds != 191565 {
			t.Fatalf("RetryAfterSeconds = %d, want 191565", e.RetryAfterSeconds)
		}
		if !e.Retryable {
			t.Fatal("Retryable = false, want true")
		}
		if IsNonTransientCredentialError(http.StatusTooManyRequests, body) {
			t.Fatal("429 must never be classified as non-transient")
		}
	})

	t.Run("retry-after http date header", func(t *testing.T) {
		target := now.Add(90 * time.Second)
		hdr := http.Header{"Retry-After": []string{target.UTC().Format(http.TimeFormat)}}
		e := upstreamHTTPStatusErrorAt(http.StatusTooManyRequests, hdr, []byte(`{"error":{"message":"rate limited"}}`), now)
		if e.RetryAfterSeconds != 90 {
			t.Fatalf("RetryAfterSeconds = %d, want 90", e.RetryAfterSeconds)
		}
		if !e.CredentialScoped {
			t.Fatal("CredentialScoped = false, want true")
		}
	})

	t.Run("fallback resets in body phrase", func(t *testing.T) {
		body := []byte(`{"error":{"message":"OpenCode Go usage limit reached (monthly, resets in 2d 5h)."}}`)
		e := upstreamHTTPStatusErrorAt(http.StatusTooManyRequests, nil, body, now)
		want := 2*86400 + 5*3600
		if e.RetryAfterSeconds != want {
			t.Fatalf("RetryAfterSeconds = %d, want %d", e.RetryAfterSeconds, want)
		}
		if !e.CredentialScoped {
			t.Fatal("CredentialScoped = false, want true")
		}
	})
}

func TestIsNonTransientCredentialError(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   bool
	}{
		{
			name:   "401 invalid credential",
			status: 401,
			body:   `{"error":{"type":"authentication_error","message":"Invalid credential"}}`,
			want:   true,
		},
		{
			name:   "402 payment required",
			status: 402,
			body:   `{"error":{"message":"Payment required"}}`,
			want:   true,
		},
		{
			name:   "403 missing go subscription with reason none",
			status: 403,
			body:   `{"error":{"type":"permission_error","message":"An active OpenCode Go subscription is required to use OpenCode Go models."},"metadata":{"workspace":"org_123","reason":"none"}}`,
			want:   true,
		},
		{
			name:   "403 account suspended",
			status: 403,
			body:   `{"error":{"type":"permission_error","message":"Account suspended"}}`,
			want:   true,
		},
		{
			name:   "403 cloudflare html challenge",
			status: 403,
			body:   `<!DOCTYPE html><html><head><title>Just a moment...</title></head><body>cf</body></html>`,
			want:   false,
		},
		{
			name:   "403 generic region block json",
			status: 403,
			body:   `{"error":{"type":"permission_error","message":"This model is not available in your region"}}`,
			want:   false,
		},
		{
			name:   "429 usage limit",
			status: 429,
			body:   `{"type":"error","error":{"type":"GoUsageLimitError","message":"OpenCode Go usage limit reached (monthly, resets in 2d 5h)."}}`,
			want:   false,
		},
		{
			name:   "500 server error",
			status: 500,
			body:   `{"error":{"message":"internal error"}}`,
			want:   false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsNonTransientCredentialError(tc.status, []byte(tc.body)); got != tc.want {
				t.Fatalf("IsNonTransientCredentialError(%d, %s) = %v, want %v", tc.status, tc.body, got, tc.want)
			}
		})
	}
}
