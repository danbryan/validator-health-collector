# Validator Health Collector

`validator-health-collector` exports Prometheus metrics for Cosmos Hub validator-set health. It collects validator concentration, signing and jailing risk, governance participation, upgrades, rolling redelegation outflow, managed-delegation exposure, and collector health data from public Cosmos REST and CometBFT RPC endpoints.

The collector discovers candidate endpoints from the Cosmos Chain Registry, validates that they serve the requested chain, and rotates away from unhealthy endpoints. REST and RPC endpoints can also be pinned explicitly. Ordinary REST health and transaction-search capability are probed separately, so a node can remain available for staking and governance while being excluded from redelegation searches.

Most metrics read current chain state. The redelegation scanner additionally depends on a Cosmos REST endpoint with a responsive transaction index for `GET /cosmos/tx/v1beta1/txs`; it does not scrape Mintscan or require an archive RPC node. The scanner runs every five minutes independently of the hourly snapshot, backfills a 168-hour rolling window on startup, and rebuilds that window from the REST index after restart. It uses bounded pagination and publishes no partial scan, so no PVC is required.

## Run locally

Requirements:

- Go 1.25 or newer
- Network access to the Cosmos Chain Registry and public Cosmos Hub endpoints

```sh
go run . -chain=cosmoshub -listen=:9090 -interval=1h \
  -redelegation-interval=5m -redelegation-window=168h \
  -managed-delegation-interval=5m
```

Metrics are available at `http://localhost:9090/metrics` and the health endpoint is available at `http://localhost:9090/health`.

The redelegation alert threshold defaults to 2% for local development when `-config` is omitted. `validator_health_redelegation_threshold_crossed_timestamp_seconds` records the event time of the most recent below-to-at/above transition and does not refresh while a source remains over threshold. It is reconstructed from the rolling event set on restart. `validator_health_redelegation_latest_event_timestamp_seconds` remains a separate dashboard freshness signal.

Production passes a Git-backed configuration file:

```yaml
redelegation:
  alert_threshold_percent: 2
managed_delegations:
  warning_jail_progress_percent: 10
  critical_jail_progress_percent: 80
  accounts:
    - name: Amina
      address: cosmos1f3vdsge09avpxsym5233xgskwv2q5s3cg57dcs
```

Use it with `-config=/etc/validator-health/config.yaml`. Thresholds may be decimal. The managed thresholds are percentages of the live maximum missed-block budget before jail, and must satisfy `0 < warning < critical < 100`. Account names and valid `cosmos` account addresses are trimmed, account addresses are canonicalized to lowercase, and both must be unique after normalization. An explicitly supplied missing or invalid file prevents startup.

## Managed delegation risk

The managed-delegation scanner discovers every current positive `uatom` delegation from the configured accounts. It aggregates overlapping accounts into one validator risk series while retaining per-account balances. Zero balances do not count.

Every five minutes it refreshes validator metadata, the active consensus set, slashing state, live slashing parameters, the latest 10 completed CometBFT commits, each sampled height's exact consensus set, and receiving redelegation entries returned by current chain state. Metrics expose jail progress, the miss rate over sampled blocks where each validator was eligible, estimated time to jail, current jailed and tombstoned state, one-time downtime and double-sign slash exposure, estimated hourly reward loss, and the amount estimated to be available or locked for another redelegation. Any receiving redelegation entry still returned by the chain locks the full current delegation for that delegator-account and destination-validator pair, regardless of its calculated balance or whether its completion timestamp has passed locally. Completion timestamps remain available as informational unlock estimates. Reward-loss metrics are omitted when their optional issuance or distribution inputs are unavailable; signing-risk metrics continue to update.

A scan publishes no partial roster. On a core query failure, the last complete metrics remain available, `validator_health_managed_delegation_scan_success` becomes zero, and its last-success timestamp does not advance.

To bypass endpoint discovery:

```sh
go run . \
  -rest=https://example-rest-endpoint \
  -rpc=https://example-rpc-endpoint
```

## Mint drift

The mint module mints per block and assumes `blocks_per_year` blocks in a year. Each hourly snapshot reads the latest block header and the header 100,000 blocks below it, divides the elapsed time by the height difference for the average block interval, and divides 31,536,000 seconds by that interval for the observed blocks per year. It publishes that next to the on-chain parameter:

- `validator_health_mint_observed_blocks_per_year` and `validator_health_mint_observed_block_time_seconds`
- `validator_health_mint_blocks_per_year_param` from `GET /cosmos/mint/v1beta1/params`
- `validator_health_mint_inflation_ratio` from `GET /cosmos/mint/v1beta1/inflation`
- `validator_health_mint_drift_window_blocks` and `validator_health_mint_drift_last_success_timestamp_seconds`

Observed divided by the parameter is how far real issuance sits from the configured inflation. An endpoint that no longer holds the older block, answers with a different height, or returns a JSON-RPC error inside a 200 response is skipped, and the older header gets three rounds of endpoint rotation. If none of them has it, nothing is published for that cycle: the gauges keep their last values and `validator_health_collector_section_success{section="mint_drift"}` reads 0. `-mint-drift-window-blocks` changes the window; 0 turns the check off.

## Governance history

Live proposals are always exported. Closed proposals are exported for 14 days by default, matching the shortest retention in the target monitoring stack. Override the bound with `-proposal-history`, for example `-proposal-history=168h`.

Proposals are listed newest first, and the scan stops at the first proposal submitted before the history window could matter. That bound is the chain's own maximum deposit period plus its longest voting period, read from the governance params each cycle. Old proposals are never read, which matters because chain upgrades can remove message types that old proposals still store, and nodes then fail to decode them.

If the proposal list still fails after an upgrade, the collector reads proposals one ID at a time, skipping deleted IDs and isolating any proposal no endpoint can decode. Undecodable proposals are counted in `validator_health_governance_unreadable_proposals`. One the collector last saw closed is ignored; one that may still be open fails the governance section, because it could be a vote nobody can see.

Turnout history is built prospectively from the collector's hourly Prometheus samples. The collector does not reconstruct old vote timelines from transactions. Entity-level vote attribution is queried only for live proposals through the current governance votes REST API; final tally, quorum, and veto state remain available even if that optional attribution query fails.

## Entity mapping

By default, every validator is treated as an independent entity. `entity.yaml` groups validators operated by the same entity so concentration metrics reflect the operator rather than individual validator records.

Pass a different map with `-entity-map=/path/to/entity.yaml`. If the specified file exists but cannot be parsed, the collector exits instead of publishing misleading ungrouped metrics.

## Container image

The `main` branch publishes an amd64 image to:

```text
ghcr.io/danbryan/validator-health-collector:v0.1.5
```

Build it locally with:

```sh
docker build -t validator-health-collector .
```

## Validate changes

```sh
go test ./...
go test -race ./collector ./config ./endpoints
go vet ./...
```
