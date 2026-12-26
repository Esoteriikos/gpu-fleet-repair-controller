// summary prints the tables in the README and docs/writeup.md from the files
// in results/.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"
)

func main() {
	kind()
	designs()
	load()
}

func read(path string, v any) {
	b, err := os.ReadFile(path)
	if err == nil {
		err = json.Unmarshal(b, v)
	}
	if err != nil {
		log.Fatalf("%s: %v", path, err)
	}
}

func kind() {
	type replay struct {
		Method    string `json:"method"`
		KillEvery string `json:"killEvery"`
		Kills     int    `json:"kills"`
		Repeated  int    `json:"repeatedRequests"`
		Hosts     []struct {
			Expected string  `json:"expected"`
			End      string  `json:"end"`
			Seconds  float64 `json:"seconds"`
		} `json:"hosts"`
	}
	type sum struct {
		replays, kills, due, back, wrong, repeated int
		seconds                                    []float64
	}
	sums := map[string]*sum{}
	files, _ := filepath.Glob("results/kind/*.json")
	for _, f := range files {
		var rs []replay
		read(f, &rs)
		for _, r := range rs {
			k := r.Method
			if r.KillEvery != "" {
				k += ", killed every " + r.KillEvery
			}
			s := sums[k]
			if s == nil {
				s = &sum{}
				sums[k] = s
			}
			s.replays++
			s.kills += r.Kills
			s.repeated += r.Repeated
			for _, h := range r.Hosts {
				if h.End != h.Expected {
					s.wrong++
				}
				if h.Expected == "Healthy" {
					s.due++
					if h.End == "Healthy" {
						s.back++
						s.seconds = append(s.seconds, h.Seconds)
					}
				}
			}
		}
	}
	fmt.Println("| Method | Replays | Kills | Repairable hosts back in service | Median time from fault, hosts that came back | Repeated BMC requests |\n|---|---|---|---|---|---|")
	for _, k := range keys(sums) {
		s := sums[k]
		sort.Float64s(s.seconds)
		med := 0.0
		if n := len(s.seconds); n > 0 {
			med = s.seconds[n/2]
		}
		fmt.Printf("| %s | %d | %d | %d of %d | %.0f s | %d |\n", k, s.replays, s.kills, s.back, s.due, med, s.repeated)
	}
	fmt.Println()
}

func designs() {
	var d struct {
		Rows []struct {
			Method   string `json:"method"`
			Delay    string `json:"bmcDelay"`
			Runs     int    `json:"interruptedRuns"`
			Repeated int    `json:"repeatedRequests"`
			Cut      int    `json:"bootsCutByASecondPowerCycle"`
			Early    int    `json:"repairableHostsRetired"`
			Left     int    `json:"healthyHostsLeftCordoned"`
			Hosts    int    `json:"hosts"`
		} `json:"rows"`
	}
	read("results/designs.json", &d)
	type sum struct{ runs, repeated, cut, early, left, hosts int }
	sums, order := map[string]*sum{}, []string{}
	for _, r := range d.Rows {
		k := fmt.Sprintf("%s | %s", r.Method, r.Delay)
		s := sums[k]
		if s == nil {
			s = &sum{}
			sums[k] = s
			order = append(order, k)
		}
		s.runs += r.Runs
		s.repeated += r.Repeated
		s.cut += r.Cut
		s.early += r.Early
		s.left += r.Left
		s.hosts += r.Hosts
	}
	fmt.Println("| Design | BMC acts after | Interrupted runs | Repeated requests | Boots cut by a second power cycle | Healthy hosts left cordoned | Repairable hosts retired |\n|---|---|---|---|---|---|---|")
	for _, k := range order {
		s := sums[k]
		fmt.Printf("| %s | %d | %d | %d | %d of %d | %d of %d |\n", k, s.runs, s.repeated, s.cut, s.left, s.hosts, s.early, s.hosts)
	}
	fmt.Println()
}

func load() {
	files, _ := filepath.Glob("results/load/*-*.json")
	fmt.Println("| Case | Hosts | Faulty | BMCs hung | Median detection | 99th percentile | Recovered | Requests sent | Repeated | CPU |\n|---|---|---|---|---|---|---|---|---|---|")
	for _, f := range files {
		if filepath.Base(f) == "first-version.json" {
			continue
		}
		var r struct {
			Case     string  `json:"case"`
			Hosts    int     `json:"hosts"`
			Faulty   int     `json:"faultyHosts"`
			Hung     int     `json:"hungBMCs"`
			P50      float64 `json:"detectionSecondsP50"`
			P99      float64 `json:"detectionSecondsP99"`
			Back     int     `json:"recovered"`
			Sent     int     `json:"requestsSent"`
			Repeated int     `json:"repeatedRequests"`
			CPU      float64 `json:"processCPUSeconds"`
			Wall     float64 `json:"wallSeconds"`
		}
		read(f, &r)
		fmt.Printf("| %s | %d | %d | %d | %.1f s | %.1f s | %d | %d | %d | %.2f cores |\n",
			r.Case, r.Hosts, r.Faulty, r.Hung, r.P50, r.P99, r.Back, r.Sent, r.Repeated, r.CPU/r.Wall)
	}
}

func keys[V any](m map[string]V) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
