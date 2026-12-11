package collector //nolint:testpackage // Exercises the private drift section directly.

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

type mintDriftChain struct {
	latest       int64
	latestTime   string
	oldTime      string
	oldMissing   bool
	wrongOld     bool
	blocksPerYr  string
	paramsStatus int
}

func (m mintDriftChain) server(t *testing.T) *httptest.Server {
	t.Helper()
	block := func(height int64, when string) string {
		return fmt.Sprintf(`{"result":{"block":{"header":{"height":"%d","time":%q}}}}`, height, when)
	}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/block" && r.URL.Query().Get("height") == "":
			_, _ = fmt.Fprint(w, block(m.latest, m.latestTime))
		case r.URL.Path == "/block":
			if m.oldMissing {
				http.Error(w, "height is not available, lowest height is 34100000", http.StatusInternalServerError)
				return
			}
			height := m.latest - DefaultMintDriftWindowBlocks
			if m.wrongOld {
				height += 500
			}
			_, _ = fmt.Fprint(w, block(height, m.oldTime))
		case strings.HasSuffix(r.URL.Path, "/mint/v1beta1/params"):
			if m.paramsStatus != 0 {
				http.Error(w, "unavailable", m.paramsStatus)
				return
			}
			_, _ = fmt.Fprintf(w, `{"params":{"blocks_per_year":%q}}`, m.blocksPerYr)
		case strings.HasSuffix(r.URL.Path, "/mint/v1beta1/inflation"):
			_, _ = fmt.Fprint(w, `{"inflation":"0.100000000000000000"}`)
		default:
			http.NotFound(w, r)
		}
	}))
}

func mintDriftCollector(url string) *Collector {
	return &Collector{
		restClient:            NewRESTClient(url),
		rpcClient:             NewRPCClient(url),
		metrics:               NewMetrics(),
		mintDriftWindowBlocks: DefaultMintDriftWindowBlocks,
	}
}

func healthyMintChain() mintDriftChain {
	return mintDriftChain{
		latest:      34124155,
		latestTime:  "2026-11-30T18:00:00Z",
		oldTime:     "2026-11-24T05:40:00Z",
		blocksPerYr: "4360000",
	}
}

func TestMintDriftPublishesObservedBlocksPerYear(t *testing.T) {
	t.Parallel()
	srv := healthyMintChain().server(t)
	defer srv.Close()
	c := mintDriftCollector(srv.URL)

	c.collectMintDrift()

	elapsed := 562800.0
	wantBlockTime := elapsed / 100000
	wantObserved := 31536000 / wantBlockTime
	if got := testutil.ToFloat64(c.metrics.MintObservedBlockTime); math.Abs(got-wantBlockTime) > 1e-9 {
		t.Errorf("block time = %v, want %v", got, wantBlockTime)
	}
	if got := testutil.ToFloat64(c.metrics.MintObservedBlocksPerYear); math.Abs(got-wantObserved) > 1e-6 {
		t.Errorf("observed blocks per year = %v, want %v", got, wantObserved)
	}
	if got := testutil.ToFloat64(c.metrics.MintBlocksPerYearParam); got != 4360000 {
		t.Errorf("parameter = %v, want 4360000", got)
	}
	if got := testutil.ToFloat64(c.metrics.MintWindowBlocks); got != 100000 {
		t.Errorf("window = %v, want 100000", got)
	}
	if got := testutil.ToFloat64(c.metrics.MintInflation); got != 0.1 {
		t.Errorf("inflation = %v, want 0.1", got)
	}
	if got := testutil.ToFloat64(c.metrics.SectionSuccess.WithLabelValues(sectionMintDrift)); got != 1 {
		t.Errorf("section success = %v, want 1", got)
	}
	if n := testutil.CollectAndCount(c.metrics, "validator_health_mint_observed_blocks_per_year"); n != 1 {
		t.Errorf("observed series exported %d times, want 1", n)
	}
}

func TestMintDriftFailuresPublishNothing(t *testing.T) {
	t.Parallel()
	cases := map[string]func(*mintDriftChain){
		"old height pruned":        func(m *mintDriftChain) { m.oldMissing = true },
		"endpoint answers another": func(m *mintDriftChain) { m.wrongOld = true },
		"clock went backwards":     func(m *mintDriftChain) { m.oldTime = "2026-12-01T00:00:00Z" },
		"params unavailable":       func(m *mintDriftChain) { m.paramsStatus = http.StatusBadGateway },
		"zero parameter":           func(m *mintDriftChain) { m.blocksPerYr = "0" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			chain := healthyMintChain()
			mutate(&chain)
			srv := chain.server(t)
			defer srv.Close()
			c := mintDriftCollector(srv.URL)

			c.collectMintDrift()

			if got := testutil.ToFloat64(c.metrics.SectionSuccess.WithLabelValues(sectionMintDrift)); got != 0 {
				t.Errorf("section success = %v, want 0", got)
			}
			for _, name := range []string{
				"validator_health_mint_observed_blocks_per_year",
				"validator_health_mint_blocks_per_year_param",
				"validator_health_mint_drift_last_success_timestamp_seconds",
			} {
				if n := testutil.CollectAndCount(c.metrics, name); n != 0 {
					t.Errorf("%s exported %d series before any successful measurement", name, n)
				}
			}
		})
	}
}

func TestMintDriftKeepsLastGoodValuesAfterFailure(t *testing.T) {
	t.Parallel()
	good := healthyMintChain().server(t)
	defer good.Close()
	c := mintDriftCollector(good.URL)
	c.collectMintDrift()
	before := testutil.ToFloat64(c.metrics.MintObservedBlocksPerYear)

	pruned := healthyMintChain()
	pruned.oldMissing = true
	bad := pruned.server(t)
	defer bad.Close()
	c.rpcClient.SetEndpoints([]string{bad.URL})
	c.collectMintDrift()

	if got := testutil.ToFloat64(c.metrics.MintObservedBlocksPerYear); got != before {
		t.Errorf("observed blocks per year changed to %v after a failed read, want %v", got, before)
	}
	if got := testutil.ToFloat64(c.metrics.SectionSuccess.WithLabelValues(sectionMintDrift)); got != 0 {
		t.Errorf("section success = %v, want 0", got)
	}
}

func TestMintDriftDisabled(t *testing.T) {
	t.Parallel()
	c := mintDriftCollector("http://127.0.0.1:1")
	c.SetMintDriftWindowBlocks(0)
	c.collectMintDrift()
	if n := testutil.CollectAndCount(c.metrics, "validator_health_collector_section_success"); n != 0 {
		t.Errorf("disabled check exported %d section series, want 0", n)
	}
}

// A gateway in front of pooled nodes passes a pruned node's JSON-RPC error
// through with a 200. The measurement must move to another endpoint instead of
// reading the empty result as a block.
func TestMintDriftRotatesPastPrunedNodeAnswering200(t *testing.T) {
	t.Parallel()

	pruned := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/block" && r.URL.Query().Get("height") != "" {
			_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","id":-1,"error":{"code":-32603,"message":"Internal error","data":"height 34183887 is not available, lowest height is 34218794"}}`)
			return
		}
		_, _ = fmt.Fprint(w, `{"jsonrpc":"2.0","id":-1,"result":{"block":{"header":{"height":"34283887","time":"2026-12-11T18:00:00Z"}}}}`)
	}))
	defer pruned.Close()

	chain := healthyMintChain()
	chain.latest = 34283887
	full := chain.server(t)
	defer full.Close()

	c := mintDriftCollector(full.URL)
	c.rpcClient.SetEndpoints([]string{pruned.URL, pruned.URL + "/", full.URL})
	c.collectMintDrift()

	if got := testutil.ToFloat64(c.metrics.SectionSuccess.WithLabelValues(sectionMintDrift)); got != 1 {
		t.Fatalf("section success = %v, want 1", got)
	}
	if got := testutil.ToFloat64(c.metrics.MintWindowBlocks); got != float64(DefaultMintDriftWindowBlocks) {
		t.Fatalf("window blocks = %v, want %d", got, DefaultMintDriftWindowBlocks)
	}
}

func TestRPCEnvelopeError(t *testing.T) {
	t.Parallel()

	cases := map[string]bool{
		`{"jsonrpc":"2.0","id":-1,"error":{"code":-32603,"message":"Internal error"}}`: true,
		`{"jsonrpc":"2.0","id":-1,"result":{}}`:                                        false,
		`{"jsonrpc":"2.0","id":-1,"error":null,"result":{}}`:                           false,
		`{"code":5,"message":"not found","details":[]}`:                                false,
		`{"params":{"error":"a field that happens to be called error"}}`:               false,
		`<html>502</html>`: false,
	}
	for body, want := range cases {
		if got := rpcEnvelopeError([]byte(body)) != nil; got != want {
			t.Errorf("rpcEnvelopeError(%s) = %v, want %v", body, got, want)
		}
	}
}
