package host

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"
)

type dashboardConfig struct {
	assets, actions []string
}

var dashboards = map[string]dashboardConfig{
	"genesis": {[]string{"app.js", "style.css", "scene.js", "orbit.svg"}, []string{"run", "pause", "reset", "step"}},
	"prism": {
		[]string{"app.js", "activity.js", "style.css", "prism.svg"},
		[]string{"run", "pause", "reset", "probe", "stop"},
	},
}

type Dashboard struct {
	server *http.Server
	URL    string
}

func StartDashboard(project Project, port string) (*Dashboard, error) {
	config, ok := dashboards[project.demo]

	if !ok {
		return nil, fmt.Errorf("%s has no host dashboard", project.demo)
	}

	num, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		return nil, fmt.Errorf("invalid dashboard port %q", port)
	}

	assets := map[string][]byte{}

	for _, asset := range append([]string{"index.html"}, config.assets...) {
		data, err := os.ReadFile(filepath.Join("web", asset))
		if err != nil {
			return nil, err
		}

		assets["/"+asset] = data
	}

	assets["/"] = assets["/index.html"]

	listener, err := net.Listen("tcp4", fmt.Sprintf("127.0.0.1:%d", num))
	if err != nil {
		return nil, err
	}

	handler := &dashboardHandler{
		project: project, config: config, assets: assets, authority: listener.Addr().String(),
		roles: append([]string{"caller"}, demoWorkers[project.demo]...),
	}

	server := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      60 * time.Second,
	}
	go func() { _ = server.Serve(listener) }()

	return &Dashboard{server: server, URL: "http://" + handler.authority}, nil
}

func (d *Dashboard) Close() error {
	return d.server.Close()
}

type dashboardHandler struct {
	project   Project
	config    dashboardConfig
	assets    map[string][]byte
	authority string
	roles     []string

	mu        sync.Mutex
	scaling   sync.Mutex
	expires   time.Time
	instances map[string][]string
	ports     []int
}

type container struct {
	ID, Service string
	Publishers  []struct {
		URL                       string
		TargetPort, PublishedPort int
	}
}

func (d *dashboardHandler) discover(ctx context.Context) (map[string][]string, []int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	if time.Now().Before(d.expires) {
		return d.instances, d.ports, nil
	}

	out, err := d.project.Compose(ctx, append([]string{"ps", "--status", "running", "--format", "json"}, d.roles...)...)
	if err != nil {
		return nil, nil, err
	}

	rows, err := decodeContainers(out)
	if err != nil {
		return nil, nil, err
	}

	instances := make(map[string][]string, len(d.roles))

	for _, role := range d.roles {
		instances[role] = []string{}
	}

	var ports []int

	for _, row := range rows {
		if _, ok := instances[row.Service]; !ok || !containerID.MatchString(row.ID) {
			return nil, nil, fmt.Errorf("unexpected container for %s", row.Service)
		}

		instances[row.Service] = append(instances[row.Service], row.ID[:12])

		for _, port := range row.Publishers {
			if port.URL == "127.0.0.1" && port.TargetPort == 8080 && port.PublishedPort > 0 &&
				port.PublishedPort <= 65535 {
				ports = append(ports, port.PublishedPort)
			}
		}
	}

	d.instances, d.ports, d.expires = instances, ports, time.Now().Add(2*time.Second)

	return instances, ports, nil
}

func decodeContainers(out string) ([]container, error) {
	var rows []container

	if len(out) > 0 && out[0] == '[' {
		err := json.Unmarshal([]byte(out), &rows)

		return rows, err
	}

	dec := json.NewDecoder(bytes.NewBufferString(out))

	for {
		var row container

		err := dec.Decode(&row)

		if errors.Is(err, io.EOF) {
			return rows, nil
		}

		if err != nil {
			return nil, err
		}

		rows = append(rows, row)
	}
}

func (d *dashboardHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().
		Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'")

	if r.Host != d.authority {
		w.WriteHeader(http.StatusForbidden)

		return
	}

	switch r.Method {
	case http.MethodGet:
		switch r.URL.Path {
		case "/api/frame":
			d.proxy(w, r, nil)
		case "/api/cluster":
			d.cluster(w, r)

		default:
			if asset, ok := d.assets[r.URL.Path]; ok {
				name := filepath.Base(r.URL.Path)

				if r.URL.Path == "/" {
					name = "index.html"
				}

				http.ServeContent(w, r, name, time.Time{}, bytes.NewReader(asset))

				return
			}

			w.WriteHeader(http.StatusNotFound)
		}

	case http.MethodPost:
		d.post(w, r)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (d *dashboardHandler) cluster(w http.ResponseWriter, r *http.Request) {
	instances, _, err := d.discover(r.Context())
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)

		return
	}

	w.Header().Set("Content-Type", "application/json")

	_ = json.NewEncoder(w).Encode(instances)
}

func (d *dashboardHandler) post(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Origin") != "http://"+d.authority || r.Header.Get("Content-Type") != "application/json" {
		w.WriteHeader(http.StatusForbidden)

		return
	}

	if r.ContentLength < 0 || r.ContentLength > 512 {
		w.WriteHeader(http.StatusRequestEntityTooLarge)

		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 512))
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)

		return
	}

	if r.URL.Path == "/api/scale" {
		var request struct {
			Role  string
			Count int
		}

		if err := json.Unmarshal(body, &request); err != nil || !slices.Contains(d.roles, request.Role) ||
			request.Count < 1 ||
			request.Count > 8 {
			w.WriteHeader(http.StatusBadRequest)

			return
		}

		d.scaling.Lock()
		defer d.scaling.Unlock()

		if _, err := d.project.Compose(r.Context(), "scale", "--no-deps", fmt.Sprintf("%s=%d", request.Role, request.Count)); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)

			return
		}

		d.mu.Lock()
		d.expires = time.Time{}
		d.mu.Unlock()
		d.cluster(w, r)

		return
	}

	for _, action := range d.config.actions {
		if "/api/"+action == r.URL.Path {
			d.proxy(w, r, body)

			return
		}
	}

	w.WriteHeader(http.StatusNotFound)
}

var backend = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

func (d *dashboardHandler) proxy(w http.ResponseWriter, r *http.Request, body []byte) {
	_, ports, err := d.discover(r.Context())
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)

		return
	}

	timeout := 4 * time.Second

	if r.URL.Path == "/api/reset" || r.URL.Path == "/api/probe" {
		timeout = 30 * time.Second
	}

	for _, port := range ports {
		code, data, err := forward(r, port, body, timeout)
		if err == nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			_, _ = w.Write(data)

			return
		}

		if r.Method == http.MethodPost {
			// A lost POST reply is ambiguous. Never replay a state change.
			break
		}
	}

	w.WriteHeader(http.StatusServiceUnavailable)
}

func forward(in *http.Request, port int, body []byte, timeout time.Duration) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(in.Context(), timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(
		ctx,
		in.Method,
		fmt.Sprintf("http://127.0.0.1:%d%s", port, in.URL.RequestURI()),
		bytes.NewReader(body),
	)
	if err != nil {
		return 0, nil, err
	}

	response, err := backend.Do(req)
	if err != nil {
		return 0, nil, err
	}

	defer response.Body.Close()

	data, err := io.ReadAll(response.Body)

	return response.StatusCode, data, err
}
