//go:build chaos

package failpoint

import (
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
)

// Enabled reports whether this binary was built with failpoints.
const Enabled = true

// probs maps a failpoint name to its crash probability per hit, from
// DF_FAILPOINTS="after_claim_commit=0.05,after_complete_commit=0.02".
var probs = mustParse(os.Getenv("DF_FAILPOINTS"))

// Inject exits the process with status 137 (as if SIGKILLed) with the
// configured probability. No deferred functions run and nothing is flushed:
// an open transaction is rolled back by Postgres when the connection drops.
func Inject(name string) {
	if p, ok := probs[name]; ok && rand.Float64() < p {
		log.Printf("failpoint %s: exiting", name)
		os.Exit(137)
	}
}

func mustParse(s string) map[string]float64 {
	m, err := Parse(s)
	if err != nil {
		log.Fatalf("DF_FAILPOINTS: %v", err)
	}
	return m
}

// Parse parses "name=prob,name=prob".
func Parse(s string) (map[string]float64, error) {
	m := map[string]float64{}
	for _, kv := range strings.Split(s, ",") {
		kv = strings.TrimSpace(kv)
		if kv == "" {
			continue
		}
		name, v, ok := strings.Cut(kv, "=")
		p, err := strconv.ParseFloat(v, 64)
		if !ok || err != nil || p < 0 || p > 1 || name == "" {
			return nil, fmt.Errorf("bad entry %q: want name=probability in [0,1]", kv)
		}
		m[name] = p
	}
	return m, nil
}
