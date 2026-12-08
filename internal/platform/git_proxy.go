package platform

import (
	"context"
	"crypto/subtle"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type gitLoopback struct {
	origin string
	key    string
	apiKey string
	server *http.Server
}

func (p *gitLoopback) close() { _ = p.server.Close() }

type gitRelayRoute func(*http.Request) (*url.URL, string, bool)

func startGitLoopback(route gitRelayRoute) (*gitLoopback, error) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	host := listener.Addr().String()
	p := &gitLoopback{origin: "http://" + host}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) {
			target, auth, _ := route(r.In)
			r.Out.URL = target
			r.Out.Host = target.Host
			r.Out.Header.Del("Authorization")
			r.Out.Header.Del("Cookie")
			r.Out.Header.Del("Proxy-Authorization")
			r.Out.Header.Del("Git-Protocol")
			if v := r.In.Header.Get("Git-Protocol"); v == "version=1" || v == "version=2" {
				r.Out.Header.Set("Git-Protocol", v)
			}
			if auth != "" {
				r.Out.Header.Set("Authorization", auth)
			}
		},
		ModifyResponse: func(r *http.Response) error {
			r.Header.Del("Set-Cookie")
			r.Header.Del("WWW-Authenticate")
			if r.StatusCode >= 300 && r.StatusCode < 400 {
				return errors.New("Git relay refuses redirects")
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			http.Error(w, "AI Builder relay could not complete the request", http.StatusBadGateway)
		},
	}
	p.server = &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    32 << 10,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Host != host || r.Header.Get("Origin") != "" || r.Header.Get("Upgrade") != "" {
				http.Error(w, "AI Builder relay request denied", http.StatusForbidden)
				return
			}
			target, _, ok := route(r)
			if !ok || target == nil {
				http.Error(w, "AI Builder relay route denied", http.StatusForbidden)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 15*time.Minute)
			defer cancel()
			proxy.ServeHTTP(w, r.WithContext(ctx))
		}),
	}
	go func() { _ = p.server.Serve(listener) }()
	return p, nil
}

func relayTarget(base *url.URL, request *http.Request, path string) *url.URL {
	target := *base
	target.Path, target.RawPath = path, ""
	target.RawQuery, target.ForceQuery = request.URL.RawQuery, request.URL.ForceQuery
	return &target
}

type runtimeGitRelay struct {
	endpoint string
	token    string
	hosts    []string
}

func (c runtimeGitRelay) start() (*gitLoopback, error) {
	base, err := url.Parse(c.endpoint)
	if err != nil {
		return nil, err
	}
	// Generate the local capability before accepting connections.
	gitKey, apiKey := randomID(), randomID()
	gitPrefix := "/git/" + gitKey + "/"
	relay, err := startGitLoopback(func(r *http.Request) (*url.URL, string, bool) {
		if suffix, ok := strings.CutPrefix(r.URL.Path, gitPrefix); ok {
			return relayTarget(base, r, "/api/v1/runtime/git-proxy/"+suffix), "Bearer " + c.token, true
		}
		if strings.HasPrefix(r.URL.Path, "/api/v1/") &&
			subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+apiKey)) == 1 {
			return relayTarget(base, r, r.URL.Path), "Bearer " + c.token, true
		}
		return nil, "", false
	})
	if err != nil {
		return nil, err
	}
	relay.key, relay.apiKey = gitKey, apiKey
	return relay, nil
}

func gitRewrite(env map[string]string, key, value string, inherit bool) error {
	valueCount, exists := env["GIT_CONFIG_COUNT"]
	if inherit && !exists {
		valueCount = os.Getenv("GIT_CONFIG_COUNT")
	}
	count := 0
	if valueCount != "" {
		var err error
		count, err = strconv.Atoi(valueCount)
		if err != nil || count < 0 || count >= 1024 {
			return errors.New("invalid GIT_CONFIG_COUNT")
		}
	}
	index := strconv.Itoa(count)
	env["GIT_CONFIG_COUNT"] = strconv.Itoa(count + 1)
	env["GIT_CONFIG_KEY_"+index] = key
	env["GIT_CONFIG_VALUE_"+index] = value
	return nil
}

func gitLoopbackRewrite(env map[string]string, from, to string, inherit bool) error {
	if err := gitRewrite(env, "url."+to+".insteadOf", from, inherit); err != nil {
		return err
	}
	return gitRewrite(env, "http."+to+".proxy", "", inherit)
}

func gitBootstrapRead(r *http.Request) bool {
	return (r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/info/refs") && r.URL.RawQuery == "service=git-upload-pack") ||
		(r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/git-upload-pack") && r.URL.RawQuery == "" && !r.URL.ForceQuery)
}

func startBootstrapGitRelay(endpoint, prefix, auth string) (*gitLoopback, error) {
	if err := aibEndpoint(endpoint); err != nil {
		return nil, err
	}
	base, _ := url.Parse(endpoint)
	key := randomID()
	relay, err := startGitLoopback(func(r *http.Request) (*url.URL, string, bool) {
		suffix, ok := strings.CutPrefix(r.URL.Path, "/"+key)
		if !ok || !strings.HasPrefix(suffix, "/") || !gitBootstrapRead(r) {
			return nil, "", false
		}
		return relayTarget(base, r, prefix+suffix), auth, true
	})
	if err == nil {
		relay.key = key
	}
	return relay, err
}

func convertGitEnv(base []string, settings map[string]string) []string {
	for key, value := range settings {
		base = append(base, key+"="+value)
	}
	return base
}

func discardGitCredential(in io.Reader) error {
	_, err := io.Copy(io.Discard, io.LimitReader(in, 64<<10))
	return err
}
func legacyGitHTTPS(env []string, base *url.URL, credential gitCredential) ([]string, func(), error) {
	key := randomID()
	remotePath := strings.TrimSuffix(base.Path, "/")
	pathPrefix := "/" + key + remotePath
	username := credential.Username
	if username == "" {
		username = "git"
	}
	if strings.ContainsAny(username, ":\x00\r\n") || strings.ContainsAny(credential.Secret, "\x00\r\n") {
		return nil, nil, errors.New("invalid HTTPS Git credential")
	}
	request := &http.Request{Header: make(http.Header)}
	request.SetBasicAuth(username, credential.Secret)
	auth := request.Header.Get("Authorization")
	relay, err := startGitLoopback(func(r *http.Request) (*url.URL, string, bool) {
		suffix, ok := strings.CutPrefix(r.URL.Path, pathPrefix)
		if !ok || (suffix != "/info/refs" && suffix != "/git-upload-pack") || !gitBootstrapRead(r) {
			return nil, "", false
		}
		return relayTarget(base, r, remotePath+suffix), auth, true
	})
	if err != nil {
		return nil, nil, err
	}
	settings := map[string]string{}
	if err := gitLoopbackRewrite(settings, "https://"+base.Host+"/", relay.origin+"/"+key+"/", false); err != nil {
		relay.close()
		return nil, nil, err
	}
	return convertGitEnv(env, settings), relay.close, nil
}
