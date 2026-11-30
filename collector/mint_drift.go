package collector

import (
	"log"
	"time"
)

// DefaultMintDriftWindowBlocks is the span between the two headers used to
// measure the block interval that blocks_per_year is compared against.
const DefaultMintDriftWindowBlocks int64 = 100000

const secondsPerYear = 365 * 24 * 60 * 60

const sectionMintDrift = "mint_drift"

// SetMintDriftWindowBlocks sets how many blocks the drift measurement spans.
// Zero or less turns the measurement off.
func (c *Collector) SetMintDriftWindowBlocks(blocks int64) {
	c.mintDriftWindowBlocks = blocks
}

// ObservedBlocksPerYear converts a measured block window into the number of
// blocks a 365-day year would hold at that pace.
func ObservedBlocksPerYear(window BlockWindow) float64 {
	return secondsPerYear / window.AverageBlockSeconds()
}

// collectMintDrift measures the block interval over a long window and publishes
// it next to the mint module's blocks_per_year parameter. The mint module mints
// per block and assumes blocks_per_year blocks in a year, so the ratio of the
// two is how far real issuance sits from the configured inflation.
//
// A failed read leaves the previous values in place and marks the section
// failed, so a pruned endpoint cannot publish a number from a shorter window.
func (c *Collector) collectMintDrift() {
	if c.mintDriftWindowBlocks <= 0 {
		return
	}
	section := c.metrics.SectionSuccess.WithLabelValues(sectionMintDrift)

	window, err := c.rpcClient.MeasureBlockWindow(c.mintDriftWindowBlocks)
	if err != nil {
		log.Printf("WARN: mint drift block window failed: %v", err)
		section.Set(0)
		return
	}
	param, err := c.restClient.QueryMintParams()
	if err != nil {
		log.Printf("WARN: mint drift params query failed: %v", err)
		section.Set(0)
		return
	}
	inflation, err := c.restClient.QueryInflation()
	if err != nil {
		log.Printf("WARN: mint drift inflation query failed: %v", err)
		section.Set(0)
		return
	}

	observed := ObservedBlocksPerYear(window)
	c.metrics.MintBlocksPerYearParam.Set(param)
	c.metrics.MintObservedBlocksPerYear.Set(observed)
	c.metrics.MintObservedBlockTime.Set(window.AverageBlockSeconds())
	c.metrics.MintWindowBlocks.Set(float64(window.LatestHeight - window.OldHeight))
	c.metrics.MintInflation.Set(inflation)
	c.metrics.MintLastSuccess.Set(float64(time.Now().Unix()))
	c.metrics.mintMeasured.Store(true)
	section.Set(1)
	log.Printf("Mint drift: heights %d to %d, %.4fs per block, %.0f observed blocks per year against a parameter of %.0f",
		window.OldHeight, window.LatestHeight, window.AverageBlockSeconds(), observed, param)
}
