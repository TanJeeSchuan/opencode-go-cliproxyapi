package plugin

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginabi"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

type keyHealthFakeHost struct {
	mu           sync.Mutex
	catalogBody  string
	authFiles    []pluginapi.HostAuthFileEntry
	savedAuths   []pluginapi.HostAuthSaveRequest
	logs         []string
	lastHTTPReq  pluginapi.HTTPRequest
	httpResp     pluginapi.HTTPResponse
	streamStatus int
	streamHdrs   http.Header
	streamBody   []byte
	streamRead   bool
}

func (f *keyHealthFakeHost) call(method string, payload []byte) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	switch method {
	case pluginabi.MethodHostAuthList:
		return hostOK(map[string]any{"files": f.authFiles}), nil
	case pluginabi.MethodHostAuthSave:
		var req pluginapi.HostAuthSaveRequest
		if err := json.Unmarshal(payload, &req); err != nil {
			return hostErr("bad_req", err.Error()), nil
		}
		f.savedAuths = append(f.savedAuths, req)
		return hostOK(pluginapi.HostAuthSaveResponse{Name: req.Name}), nil
	case pluginabi.MethodHostLog:
		f.logs = append(f.logs, string(payload))
		return hostOK(map[string]any{}), nil
	case pluginabi.MethodHostHTTPDo:
		var req pluginapi.HTTPRequest
		if err := json.Unmarshal(payload, &req); err != nil {
			return hostErr("bad_req", err.Error()), nil
		}
		if req.Method == http.MethodGet && strings.HasSuffix(req.URL, "/models") {
			return hostOK(pluginapi.HTTPResponse{
				StatusCode: http.StatusOK,
				Headers:    http.Header{"Content-Type": []string{"application/json"}},
				Body:       []byte(f.catalogBody),
			}), nil
		}
		f.lastHTTPReq = req
		return hostOK(f.httpResp), nil
	case pluginabi.MethodHostHTTPDoStream:
		var req pluginapi.HTTPRequest
		if err := json.Unmarshal(payload, &req); err != nil {
			return hostErr("bad_req", err.Error()), nil
		}
		f.lastHTTPReq = req
		f.streamRead = false
		return hostOK(hostStreamStartResp{
			StatusCode: f.streamStatus,
			Headers:    f.streamHdrs,
			StreamID:   "up-stream-1",
		}), nil
	case pluginabi.MethodHostHTTPStreamRead:
		if f.streamRead {
			return hostOK(hostStreamReadResp{Done: true}), nil
		}
		f.streamRead = true
		return hostOK(hostStreamReadResp{Payload: f.streamBody, Done: true}), nil
	case pluginabi.MethodHostHTTPStreamClose:
		return hostOK(map[string]any{}), nil
	default:
		return hostOK(map[string]any{}), nil
	}
}

func setupHealthManager(t *testing.T, fh *keyHealthFakeHost, extraYAML string) *Manager {
	t.Helper()
	if fh.catalogBody == "" {
		fh.catalogBody = `{"data":[
			{"id":"step-5","type":"chat","api":{"chat-completions":{}},"recommended_api":"chat-completions"},
			{"id":"gpt-6-luna-decision","type":"decision","api":{"systemone":{}},"recommended_api":"systemone"}
		]}`
	}
	if len(fh.authFiles) == 0 {
		fh.authFiles = []pluginapi.HostAuthFileEntry{
			{ID: "opencode-go-key-test", Name: "OpenCode-Go-2.json", Provider: ProviderID, Path: "/auths/OpenCode-Go-2.json"},
		}
	}
	cfgYAML := "api-keys:\n  - value: sk-test-key\n" + extraYAML
	mgr := NewManager(NewHostBridge(fh.call))
	t.Cleanup(func() { _, _ = mgr.HandleCall(pluginabi.MethodPluginShutdown, []byte(`{}`)) })
	regPayload, _ := json.Marshal(lifecycleRequest{ConfigYAML: []byte(cfgYAML)})
	raw, err := mgr.HandleCall(pluginabi.MethodPluginRegister, regPayload)
	if err != nil {
		t.Fatalf("register err: %v", err)
	}
	var env pluginabi.Envelope
	if err := json.Unmarshal(raw, &env); err != nil || !env.OK {
		t.Fatalf("register failed: %s", raw)
	}
	// Ignore any auth-save calls during initial materialization.
	fh.mu.Lock()
	fh.savedAuths = nil
	fh.mu.Unlock()
	return mgr
}

func TestRateLimit429SleepsCredentialWithoutDisabling(t *testing.T) {
	body := []byte(`{"type":"error","error":{"type":"GoUsageLimitError","message":"OpenCode Go usage limit reached (monthly, resets in 2d 5h)."},"metadata":{"limitName":"monthly"}}`)
	hdrs := http.Header{"Retry-After": []string{"191565"}}

	for _, stream := range []bool{false, true} {
		name := "non-stream"
		if stream {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) {
			fh := &keyHealthFakeHost{
				httpResp:     pluginapi.HTTPResponse{StatusCode: http.StatusTooManyRequests, Headers: hdrs, Body: body},
				streamStatus: http.StatusTooManyRequests,
				streamHdrs:   hdrs,
				streamBody:   body,
			}
			mgr := setupHealthManager(t, fh, "")
			reqBytes, _ := json.Marshal(executorRequest{
				ExecutorRequest: pluginapi.ExecutorRequest{
					AuthID:          "opencode-go-key-test",
					AuthProvider:    ProviderID,
					Model:           "opencode-go/step-5",
					SourceFormat:    "openai",
					Stream:          stream,
					OriginalRequest: []byte(`{"model":"opencode-go/step-5","messages":[{"role":"user","content":"hi"}]}`),
					AuthAttributes:  map[string]string{"api_key": "sk-test-key", "path": "/auths/OpenCode-Go-2.json"},
					StorageJSON:     []byte(`{"type":"opencode-go","id":"opencode-go-key-test","api_key":"sk-test-key"}`),
				},
			})
			method := pluginabi.MethodExecutorExecute
			if stream {
				method = pluginabi.MethodExecutorExecuteStream
			}
			raw, err := mgr.HandleCall(method, reqBytes)
			if err != nil {
				t.Fatalf("HandleCall err: %v", err)
			}
			var env pluginabi.Envelope
			if err := json.Unmarshal(raw, &env); err != nil {
				t.Fatalf("unmarshal envelope: %v", err)
			}
			if env.OK || env.Error == nil {
				t.Fatalf("expected error envelope, got %s", raw)
			}
			if env.Error.HTTPStatus != http.StatusTooManyRequests {
				t.Fatalf("HTTPStatus = %d, want 429", env.Error.HTTPStatus)
			}
			if env.Error.RetryAfterSeconds != 191565 {
				t.Fatalf("RetryAfterSeconds = %d, want 191565", env.Error.RetryAfterSeconds)
			}
			if !env.Error.CredentialScoped {
				t.Fatal("CredentialScoped = false, want true")
			}
			if !env.Error.Retryable {
				t.Fatal("Retryable = false, want true")
			}
			fh.mu.Lock()
			saves := len(fh.savedAuths)
			fh.mu.Unlock()
			if saves != 0 {
				t.Fatalf("429 must not auto-disable credential, got %d AuthSave calls", saves)
			}
		})
	}
}

func TestNonTransientErrorsAutoDisableCredential(t *testing.T) {
	cases := []struct {
		name        string
		status      int
		body        string
		stream      bool
		omitPath    bool
		wantDisable bool
	}{
		{
			name:        "401 non-stream disables",
			status:      401,
			body:        `{"error":{"type":"authentication_error","message":"Invalid credential"}}`,
			wantDisable: true,
		},
		{
			name:        "401 stream disables",
			status:      401,
			body:        `{"error":{"type":"authentication_error","message":"Invalid credential"}}`,
			stream:      true,
			wantDisable: true,
		},
		{
			name:        "403 missing subscription disables via AuthList fallback",
			status:      403,
			body:        `{"error":{"type":"permission_error","message":"An active OpenCode Go subscription is required to use OpenCode Go models."},"metadata":{"workspace":"org_1","reason":"none"}}`,
			omitPath:    true,
			wantDisable: true,
		},
		{
			name:        "403 cloudflare html does not disable",
			status:      403,
			body:        `<!DOCTYPE html><html><body>Just a moment...</body></html>`,
			wantDisable: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fh := &keyHealthFakeHost{
				httpResp:     pluginapi.HTTPResponse{StatusCode: tc.status, Body: []byte(tc.body)},
				streamStatus: tc.status,
				streamBody:   []byte(tc.body),
			}
			mgr := setupHealthManager(t, fh, "")
			attrs := map[string]string{"api_key": "sk-test-key"}
			if !tc.omitPath {
				attrs["path"] = "/auths/OpenCode-Go-2.json"
			}
			reqBytes, _ := json.Marshal(executorRequest{
				ExecutorRequest: pluginapi.ExecutorRequest{
					AuthID:          "opencode-go-key-test",
					AuthProvider:    ProviderID,
					Model:           "opencode-go/step-5",
					SourceFormat:    "openai",
					Stream:          tc.stream,
					OriginalRequest: []byte(`{"model":"opencode-go/step-5","messages":[{"role":"user","content":"hi"}]}`),
					AuthAttributes:  attrs,
					StorageJSON:     []byte(`{"type":"opencode-go","id":"opencode-go-key-test","label":"OpenCode Go 2","priority":5,"api_key":"sk-test-key"}`),
				},
			})
			method := pluginabi.MethodExecutorExecute
			if tc.stream {
				method = pluginabi.MethodExecutorExecuteStream
			}
			raw, err := mgr.HandleCall(method, reqBytes)
			if err != nil {
				t.Fatalf("HandleCall err: %v", err)
			}
			var env pluginabi.Envelope
			if err := json.Unmarshal(raw, &env); err != nil || env.OK || env.Error == nil {
				t.Fatalf("expected error envelope, got %s", raw)
			}
			fh.mu.Lock()
			saves := append([]pluginapi.HostAuthSaveRequest(nil), fh.savedAuths...)
			fh.mu.Unlock()
			if !tc.wantDisable {
				if len(saves) != 0 {
					t.Fatalf("unexpected AuthSave calls: %d", len(saves))
				}
				return
			}
			if len(saves) != 1 {
				t.Fatalf("AuthSave calls = %d, want 1", len(saves))
			}
			if saves[0].Name != "OpenCode-Go-2.json" {
				t.Fatalf("saved Name = %q, want OpenCode-Go-2.json", saves[0].Name)
			}
			var saved map[string]any
			if err := json.Unmarshal(saves[0].JSON, &saved); err != nil {
				t.Fatalf("unmarshal saved JSON: %v", err)
			}
			if disabled, _ := saved["disabled"].(bool); !disabled {
				t.Fatalf("saved disabled = %v, want true", saved["disabled"])
			}
			if saved["api_key"] != "sk-test-key" || saved["label"] != "OpenCode Go 2" {
				t.Fatalf("existing auth fields not preserved: %v", saved)
			}
			if !env.Error.Retryable || !env.Error.CredentialScoped {
				t.Fatalf("expected Retryable=true CredentialScoped=true, got %+v", env.Error)
			}
		})
	}
}

func TestDecisionsRouteExecutionAndFormatValidation(t *testing.T) {
	upstreamResp := `{"model":"gpt-6-luna-decision","answers":[{"name":"ok","probability":0.96}]}`
	fh := &keyHealthFakeHost{
		httpResp: pluginapi.HTTPResponse{
			StatusCode: http.StatusOK,
			Headers:    http.Header{"Content-Type": []string{"application/json"}},
			Body:       []byte(upstreamResp),
		},
	}
	mgr := setupHealthManager(t, fh, "decisions-url: https://custom.decisions.test/v1/decisions\n")

	// Registration must advertise openai-decisions format.
	var regEnv pluginabi.Envelope
	_ = json.Unmarshal(registrationEnvelope(), &regEnv)
	var regRes registrationResult
	_ = json.Unmarshal(regEnv.Result, &regRes)
	if !slices.Contains(regRes.Capabilities.ExecutorInputFormats, "openai-decisions") ||
		!slices.Contains(regRes.Capabilities.ExecutorOutputFormats, "openai-decisions") {
		t.Fatalf("registration formats missing openai-decisions: in=%v out=%v",
			regRes.Capabilities.ExecutorInputFormats, regRes.Capabilities.ExecutorOutputFormats)
	}

	// model.static must advertise SupportsDecisions=true for decision models only.
	rawModels, err := mgr.HandleCall(pluginabi.MethodModelStatic, nil)
	if err != nil {
		t.Fatalf("model.static err: %v", err)
	}
	var modelsEnv pluginabi.Envelope
	_ = json.Unmarshal(rawModels, &modelsEnv)
	var modelsResp pluginapi.ModelResponse
	_ = json.Unmarshal(modelsEnv.Result, &modelsResp)
	seenSupports := map[string]bool{}
	for _, mo := range modelsResp.Models {
		seenSupports[mo.ID] = mo.SupportsDecisions
	}
	if !seenSupports["opencode-go/gpt-6-luna-decision"] || seenSupports["opencode-go/step-5"] {
		t.Fatalf("SupportsDecisions map = %v, want true for decision model and false for chat", seenSupports)
	}

	// Happy path: openai-decisions -> DecisionsURL with rewritten upstream model.
	reqBody := `{"model":"opencode-go/gpt-6-luna-decision","input":"hi","questions":[{"type":"predicate","name":"ok","instructions":"is ok?"}]}`
	reqBytes, _ := json.Marshal(executorRequest{
		ExecutorRequest: pluginapi.ExecutorRequest{
			AuthID:          "opencode-go-key-test",
			AuthProvider:    ProviderID,
			Model:           "opencode-go/gpt-6-luna-decision",
			SourceFormat:    "openai-decisions",
			Payload:         []byte(reqBody),
			OriginalRequest: []byte(reqBody),
			AuthAttributes:  map[string]string{"api_key": "sk-test-key"},
		},
	})
	raw, err := mgr.HandleCall(pluginabi.MethodExecutorExecute, reqBytes)
	if err != nil {
		t.Fatalf("HandleCall err: %v", err)
	}
	var env pluginabi.Envelope
	if err := json.Unmarshal(raw, &env); err != nil || !env.OK {
		t.Fatalf("expected OK envelope, got %s", raw)
	}
	var execResp pluginapi.ExecutorResponse
	_ = json.Unmarshal(env.Result, &execResp)
	if string(execResp.Payload) != upstreamResp {
		t.Fatalf("payload = %s, want %s", execResp.Payload, upstreamResp)
	}
	if fh.lastHTTPReq.URL != "https://custom.decisions.test/v1/decisions" {
		t.Fatalf("URL = %q, want https://custom.decisions.test/v1/decisions", fh.lastHTTPReq.URL)
	}
	if fh.lastHTTPReq.Headers.Get("Authorization") != "Bearer sk-test-key" {
		t.Fatalf("Authorization = %q", fh.lastHTTPReq.Headers.Get("Authorization"))
	}
	if fh.lastHTTPReq.Headers.Get("x-opencode-session") != "" {
		t.Fatalf("unexpected x-opencode-session header on decisions: %q", fh.lastHTTPReq.Headers.Get("x-opencode-session"))
	}
	var sent map[string]any
	if err := json.Unmarshal(fh.lastHTTPReq.Body, &sent); err != nil {
		t.Fatalf("unmarshal sent body: %v", err)
	}
	if sent["model"] != "gpt-6-luna-decision" {
		t.Fatalf("sent model = %v, want gpt-6-luna-decision", sent["model"])
	}

	// Format mismatch (chat to decision model) -> 400 request fault.
	badReq, _ := json.Marshal(executorRequest{
		ExecutorRequest: pluginapi.ExecutorRequest{
			AuthID:          "opencode-go-key-test",
			AuthProvider:    ProviderID,
			Model:           "opencode-go/gpt-6-luna-decision",
			SourceFormat:    "openai",
			OriginalRequest: []byte(`{"model":"opencode-go/gpt-6-luna-decision","messages":[{"role":"user","content":"hi"}]}`),
			AuthAttributes:  map[string]string{"api_key": "sk-test-key"},
		},
	})
	rawBad, _ := mgr.HandleCall(pluginabi.MethodExecutorExecute, badReq)
	var badEnv pluginabi.Envelope
	_ = json.Unmarshal(rawBad, &badEnv)
	if badEnv.OK || badEnv.Error == nil || badEnv.Error.HTTPStatus != http.StatusBadRequest {
		t.Fatalf("format mismatch = %s, want HTTP 400", rawBad)
	}
}
