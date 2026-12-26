// devfleet is the development setup for kind and CI. "serve" exposes Redfish
// and dcgm-exporter endpoints for the hosts in a scenario file. "burnin" is the
// qualification Job used with them; it asks the same process for a verdict.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Esoteriikos/gpu-fleet-repair-controller/hack/devfleet/fleet"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "burnin" {
		os.Exit(burnin(os.Args[2:]))
	}
	args := os.Args[1:]
	if len(args) > 0 && args[0] == "serve" {
		args = args[1:]
	}
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	scenarioPath := fs.String("scenario", "hack/devfleet/scenarios/default.yaml", "scenario YAML file")
	redfishAddr := fs.String("redfish-addr", ":8000", "Redfish listen address")
	dcgmAddr := fs.String("dcgm-addr", ":9400", "dcgm-exporter listen address")
	_ = fs.Parse(args)

	sc, err := fleet.LoadScenario(*scenarioPath)
	if err != nil {
		log.Fatalf("load scenario: %v", err)
	}
	hosts := fleet.NewFleet(sc, nil)
	log.Printf("scenario %q: %d hosts; redfish on %s, dcgm on %s", sc.Name, len(sc.Hosts), *redfishAddr, *dcgmAddr)

	rf := &http.Server{Addr: *redfishAddr, Handler: logRequests(fleet.RedfishHandler(hosts)), ReadHeaderTimeout: 5 * time.Second}
	dc := &http.Server{Addr: *dcgmAddr, Handler: fleet.DCGMHandler(hosts), ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 2)
	go func() { errc <- rf.ListenAndServe() }()
	go func() { errc <- dc.ListenAndServe() }()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	select {
	case <-ctx.Done():
	case err := <-errc:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("serve: %v", err)
		}
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = rf.Shutdown(shutdownCtx)
	_ = dc.Shutdown(shutdownCtx)
}

// logRequests prints every Redfish action. Reads are quiet.
func logRequests(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			log.Printf("redfish %s %s", r.Method, r.URL.Path)
		}
		h.ServeHTTP(w, r)
	})
}

// burnin exits 0 on pass, 1 on fail and 2 when it could not run.
func burnin(args []string) int {
	fs := flag.NewFlagSet("burnin", flag.ExitOnError)
	endpoint := fs.String("metrics-endpoint", os.Getenv("METRICS_ENDPOINT"), "the host's metrics URL")
	dur := fs.Duration("duration", 5*time.Second, "how long to run")
	_ = fs.Parse(args)
	base := strings.TrimSuffix(*endpoint, "/metrics")
	client := &http.Client{Timeout: 10 * time.Second}
	post := func(path string, out any) error {
		resp, err := client.Post(base+path, "application/json", nil)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode/100 != 2 {
			return fmt.Errorf("%s: %s", path, resp.Status)
		}
		if out == nil {
			return nil
		}
		return json.NewDecoder(resp.Body).Decode(out)
	}
	if err := post("/burnin/start", nil); err != nil {
		fmt.Fprintln(os.Stderr, "burnin:", err)
		return 2
	}
	time.Sleep(*dur)
	var v struct {
		Pass    bool     `json:"pass"`
		Reasons []string `json:"reasons"`
	}
	if err := post("/burnin/verdict", &v); err != nil {
		fmt.Fprintln(os.Stderr, "burnin:", err)
		return 2
	}
	fmt.Printf("%s: pass=%t %v\n", os.Getenv("HOST_NAME"), v.Pass, v.Reasons)
	if v.Pass {
		return 0
	}
	return 1
}
