package redfish

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// TestNoEffect decides which failed requests may be sent again, so a wrong
// answer here is a repeated power cycle.
func TestNoEffect(t *testing.T) {
	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
		want    bool
	}{
		{"400", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(400) }, true},
		{"401", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(401) }, true},
		{"307 is not followed", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/elsewhere", 307) }, true},
		{"408", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(408) }, false},
		{"500", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }, false},
		{"dropped mid-request", func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, false},
		{"slow answer", func(_ http.ResponseWriter, r *http.Request) { time.Sleep(300 * time.Millisecond) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1); tc.handler(w, r) }))
			defer s.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			err := New(s.URL, "", "", false).Reset(ctx, "sys", PowerCycle)
			if err == nil || NoEffect(err) != tc.want {
				t.Errorf("err %v, NoEffect %t, want %t", err, NoEffect(err), tc.want)
			}
			if n := hits.Load(); n != 1 {
				t.Errorf("the client sent %d requests", n)
			}
		})
	}
	s := httptest.NewServer(nil)
	s.Close()
	if err := New(s.URL, "", "", false).Reset(context.Background(), "sys", PowerCycle); !NoEffect(err) {
		t.Errorf("closed port: %v", err)
	}
	s = httptest.NewTLSServer(nil)
	defer s.Close()
	if err := New(s.URL, "", "", false).Reset(context.Background(), "sys", PowerCycle); !NoEffect(err) {
		t.Errorf("unknown certificate: %v", err)
	}
}

func TestGPUOrderAndEventLogDiscovery(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/redfish/v1/Systems/s/Processors", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"Members":[{"@odata.id":"/p/GPU_10"},{"@odata.id":"/p/CPU_0"},{"@odata.id":"/p/GPU_2"}]}`)
	})
	mux.HandleFunc("/p/{id}", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"Id":%q,"ProcessorType":%q}`, r.PathValue("id"), r.PathValue("id")[:3])
	})
	mux.HandleFunc("/redfish/v1/Systems/s/LogServices", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"Members":[{"@odata.id":"/l/Dump"},{"@odata.id":"/l/EventLog"}]}`)
	})
	mux.HandleFunc("/l/EventLog/Entries", func(w http.ResponseWriter, r *http.Request) {
		if u, p, _ := r.BasicAuth(); u != "admin" || p != "pw" {
			w.WriteHeader(401)
			return
		}
		fmt.Fprint(w, `{"Members":[{"Id":"7","Severity":"Critical"}]}`)
	})
	s := httptest.NewServer(mux)
	defer s.Close()
	c := New(s.URL+"/", "admin", "pw", false)
	gpus, err := c.GPUs(context.Background(), "s")
	if err != nil || len(gpus) != 2 || gpus[0].ID != "GPU_2" || gpus[1].ID != "GPU_10" {
		t.Errorf("%v %v", gpus, err)
	}
	log, err := c.EventLog(context.Background(), "s")
	if err != nil || len(log) != 1 || log[0].ID != "7" {
		t.Errorf("%v %v", log, err)
	}
}
