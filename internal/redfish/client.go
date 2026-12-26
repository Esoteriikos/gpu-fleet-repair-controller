// Package redfish is a small client for the parts of DMTF Redfish the
// controller uses: read a ComputerSystem, reset it, reset one of its GPU
// processors, and read its event log.
package redfish

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path"
	"sort"
	"strings"
	"time"
)

// Redfish ResetType values the controller sends.
const (
	PowerCycle     = "PowerCycle"
	FullPowerCycle = "FullPowerCycle"
	ForceRestart   = "ForceRestart"
)

const maxBody = 16 << 20

// System is the subset of ComputerSystem the controller reads.
type System struct {
	ID         string `json:"Id"`
	PowerState string `json:"PowerState"`
	// LastResetTime is optional in the schema (ComputerSystem v1.12).
	LastResetTime string `json:"LastResetTime"`
	Status        struct {
		Health       string `json:"Health"`
		HealthRollup string `json:"HealthRollup"`
	} `json:"Status"`
	Actions struct {
		Reset struct {
			Allowed []string `json:"ResetType@Redfish.AllowableValues"`
		} `json:"#ComputerSystem.Reset"`
	} `json:"Actions"`
}

// Supports reports whether the system accepts a ResetType. A BMC that does
// not list its values gets the benefit of the doubt.
func (s *System) Supports(resetType string) bool {
	if len(s.Actions.Reset.Allowed) == 0 {
		return true
	}
	for _, v := range s.Actions.Reset.Allowed {
		if v == resetType {
			return true
		}
	}
	return false
}

// GPU is one Processor resource with ProcessorType GPU.
type GPU struct {
	ID   string `json:"Id"`
	UUID string `json:"UUID"`
	Type string `json:"ProcessorType"`
}

// LogEntry is one event log record.
type LogEntry struct {
	ID       string `json:"Id"`
	Severity string `json:"Severity"`
	Created  string `json:"Created"`
	Message  string `json:"Message"`
}

// After reports whether the entry was created after t. Entries whose time
// cannot be read are treated as old, so they never trigger a repair.
func (e LogEntry) After(t time.Time) bool {
	c, err := time.Parse(time.RFC3339, e.Created)
	return err == nil && c.After(t)
}

// Client talks to one BMC.
type Client struct {
	Base     string
	Username string
	Password string
	HTTP     *http.Client
}

var (
	verified = newHTTP(false)
	insecure = newHTTP(true)
)

func newHTTP(skipVerify bool) *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if skipVerify {
		tr.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} //nolint:gosec // chosen per host in the GpuHost spec
	}
	return &http.Client{
		Transport: tr,
		Timeout:   15 * time.Second,
		// A redirected POST could be delivered twice, so redirects are errors.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// New builds a client for a BMC base URL such as https://10.0.12.7.
func New(base, username, password string, skipVerify bool) *Client {
	h := verified
	if skipVerify {
		h = insecure
	}
	return &Client{Base: strings.TrimRight(base, "/"), Username: username, Password: password, HTTP: h}
}

// Error is a non-2xx Redfish response.
type Error struct {
	Code int
	Body string
}

func (e *Error) Error() string {
	return fmt.Sprintf("redfish: HTTP %d: %s", e.Code, strings.TrimSpace(e.Body))
}

// NoEffect reports whether a failed request provably changed nothing: the
// connection was never made, or the BMC answered with a status below 500.
// Timeouts, dropped connections and 5xx answers are not proof.
func NoEffect(err error) bool {
	var he *Error
	if errors.As(err, &he) {
		return he.Code < 500 && he.Code != http.StatusRequestTimeout
	}
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" {
		return true
	}
	var cert *tls.CertificateVerificationError
	return errors.As(err, &cert)
}

// Rejected reports whether the BMC understood a request and said no. A login
// problem, a busy BMC or no answer at all is not a rejection of the request.
func Rejected(err error) bool {
	var he *Error
	if !errors.As(err, &he) || he.Code >= 500 {
		return false
	}
	switch he.Code {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusRequestTimeout, http.StatusTooManyRequests:
		return false
	}
	return true
}

func (c *Client) do(ctx context.Context, method, p string, body, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.Base+p, rd)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.Username != "" {
		req.SetBasicAuth(c.Username, c.Password)
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if resp.StatusCode/100 != 2 {
		return &Error{Code: resp.StatusCode, Body: string(data)}
	}
	if out == nil {
		return nil
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(data, out)
}

func systemPath(id string) string { return "/redfish/v1/Systems/" + url.PathEscape(id) }

// GetSystem reads one ComputerSystem.
func (c *Client) GetSystem(ctx context.Context, id string) (*System, error) {
	var s System
	if err := c.do(ctx, http.MethodGet, systemPath(id), nil, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

type collection struct {
	Members []struct {
		ID string `json:"@odata.id"`
	} `json:"Members"`
}

// GPUs lists the system's Processors of type GPU, in natural name order, so
// GPU2 comes before GPU10.
func (c *Client) GPUs(ctx context.Context, id string) ([]GPU, error) {
	var coll collection
	if err := c.do(ctx, http.MethodGet, systemPath(id)+"/Processors", nil, &coll); err != nil {
		return nil, err
	}
	var out []GPU
	for _, m := range coll.Members {
		var g GPU
		if err := c.do(ctx, http.MethodGet, m.ID, nil, &g); err != nil {
			return nil, err
		}
		if g.Type == "GPU" {
			out = append(out, g)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i].ID, out[j].ID
		if len(a) != len(b) {
			return len(a) < len(b)
		}
		return a < b
	})
	return out, nil
}

// Reset posts ComputerSystem.Reset.
func (c *Client) Reset(ctx context.Context, id, resetType string) error {
	return c.do(ctx, http.MethodPost, systemPath(id)+"/Actions/ComputerSystem.Reset",
		map[string]string{"ResetType": resetType}, nil)
}

// ResetGPU posts Processor.Reset on one GPU.
func (c *Client) ResetGPU(ctx context.Context, id, processor string) error {
	return c.do(ctx, http.MethodPost, systemPath(id)+"/Processors/"+url.PathEscape(processor)+"/Actions/Processor.Reset",
		map[string]string{"ResetType": ForceRestart}, nil)
}

// EventLog reads the system event log. Vendors name the log service
// differently, so the first one that looks like an event log is used.
func (c *Client) EventLog(ctx context.Context, id string) ([]LogEntry, error) {
	var services collection
	if err := c.do(ctx, http.MethodGet, systemPath(id)+"/LogServices", nil, &services); err != nil {
		return nil, err
	}
	for _, want := range []string{"sel", "eventlog", "event", "log"} {
		for _, m := range services.Members {
			if !strings.Contains(strings.ToLower(path.Base(m.ID)), want) {
				continue
			}
			var entries struct {
				Members []LogEntry `json:"Members"`
			}
			if err := c.do(ctx, http.MethodGet, m.ID+"/Entries", nil, &entries); err != nil {
				return nil, err
			}
			return entries.Members, nil
		}
	}
	return nil, nil
}
