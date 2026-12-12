// Command monitoring renders Datadog dashboards and monitors ("monitoring as
// code") for the golphin modules a Go binary uses. It detects the used modules
// via `go list -deps`, renders one dashboard + one error-rate monitor per module,
// and writes the JSON files to the output directory. With -apply it also pushes
// them to the Datadog API (needs DD_API_KEY + DD_APP_KEY).
//
// Usage:
//
//	go run ./cmd/monitoring -service my-service ./example/cmd/worker -out ./dashboards
//	go run ./cmd/monitoring -service my-service -apply ./example/cmd/worker
package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"

	"github.com/gustavogitzel/golphin/monitoring"
	"github.com/gustavogitzel/golphin/monitoring/datadog"
)

func main() {
	service := flag.String("service", "", "Datadog service name (the service: tag)")
	out := flag.String("out", "dashboards", "output directory for the rendered JSON files")
	notifications := flag.String("notifications", "", "monitor @-notifications (e.g. @slack-team)")
	apply := flag.Bool("apply", false, "apply to Datadog via API (needs DD_API_KEY + DD_APP_KEY)")
	flag.Parse()

	if *service == "" {
		log.Fatal("usage: monitoring -service <name> <pkg-path> [-out <dir>] [-apply] [-notifications <@...>]")
	}
	if flag.NArg() != 1 {
		log.Fatal("expected exactly one package path argument (e.g. ./example/cmd/worker)")
	}
	pkgPath := flag.Arg(0)

	groups, err := monitoring.DetectGroups(pkgPath)
	if err != nil {
		log.Fatalf("detect: %v", err)
	}
	if len(groups) == 0 {
		log.Fatalf("no golphin modules detected for %s", pkgPath)
	}

	opts := datadog.Options{Service: *service, Notifications: *notifications}
	dashboardsDir := filepath.Join(*out, "dashboards")
	monitorsDir := filepath.Join(*out, "monitors")
	if err := os.MkdirAll(dashboardsDir, 0o755); err != nil {
		log.Fatalf("mkdir %s: %v", dashboardsDir, err)
	}
	if err := os.MkdirAll(monitorsDir, 0o755); err != nil {
		log.Fatalf("mkdir %s: %v", monitorsDir, err)
	}

	var api *client
	if *apply {
		api, err = newClient()
		if err != nil {
			log.Fatalf("apply: %v", err)
		}
	}

	// One dashboard per service, containing a group section per module.
	dashboard, err := datadog.RenderDashboard(groups, opts)
	if err != nil {
		log.Fatalf("render dashboard: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dashboardsDir, *service+".json"), dashboard, 0o644); err != nil {
		log.Fatalf("write dashboard: %v", err)
	}
	if api != nil {
		if err := api.post("/api/v1/dashboard", dashboard); err != nil {
			log.Fatalf("apply dashboard: %v", err)
		}
	}
	fmt.Printf("rendered dashboard → %s/%s.json (%d modules)\n", dashboardsDir, *service, len(groups))

	// One error-rate monitor per module.
	for _, g := range groups {
		monitor, err := datadog.RenderMonitor(g, opts)
		if err != nil {
			log.Fatalf("render monitor %s: %v", g.ID, err)
		}
		if err := os.WriteFile(filepath.Join(monitorsDir, g.ID+".json"), monitor, 0o644); err != nil {
			log.Fatalf("write monitor %s: %v", g.ID, err)
		}
		if api != nil {
			if err := api.post("/api/v1/monitor", monitor); err != nil {
				log.Fatalf("apply monitor %s: %v", g.ID, err)
			}
		}
	}
	fmt.Printf("rendered %d monitors → %s/\n", len(groups), monitorsDir)
	fmt.Printf("done: %d modules → %s\n", len(groups), *out)
}

// client is a minimal Datadog API client.
type client struct {
	baseURL string
	apiKey  string
	appKey  string
	http    *http.Client
}

func newClient() (*client, error) {
	apiKey := os.Getenv("DD_API_KEY")
	appKey := os.Getenv("DD_APP_KEY")
	if apiKey == "" || appKey == "" {
		return nil, fmt.Errorf("DD_API_KEY and DD_APP_KEY must be set")
	}
	site := os.Getenv("DD_SITE")
	if site == "" {
		site = "datadoghq.com"
	}
	return &client{
		baseURL: "https://api." + site,
		apiKey:  apiKey,
		appKey:  appKey,
		http:    &http.Client{},
	}, nil
}

func (c *client) post(path string, body []byte) error {
	req, err := http.NewRequest(http.MethodPost, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("DD-API-KEY", c.apiKey)
	req.Header.Set("DD-APPLICATION-KEY", c.appKey)
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("POST %s: %s: %s", path, resp.Status, string(respBody))
	}
	return nil
}
