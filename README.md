# Deribit Vol Feed

Deribit Vol Feed is a real-time crypto options implied volatility feed. It consumes Deribit option order book data and reference prices from Kafka, calculates five-level bid and ask implied volatility ladders for each strike and expiry, and publishes normalized volatility state and delta topics for downstream pricing, volatility surface, and analytics systems.

Live dashboard: [DerivaSys Crypto Options Volatility Surface Dashboard](https://dashboard.derivasys.com/)

## What It Does

- Consumes `quotes.book_state.deribit`
- Consumes `quotes.reference_state.deribit`
- Publishes `quotes.vol_state.deribit`
- Publishes `quotes.vol_delta.deribit`

The service converts 5-deep option books into per-strike implied volatility ladders. Each row includes the best bid vol, best ask vol, up to five bid levels, up to five ask levels, and the source instrument metadata needed by downstream consumers.

## Why It Exists

This service is the market-data bridge between raw Deribit option quotes and trader-facing crypto volatility products. It is designed for:

- Crypto options volatility surfaces
- Real-time implied volatility analytics
- Smile, skew, and term-structure monitoring
- Kafka-based derivatives market-data pipelines
- Low-latency downstream consumers that need both state and delta streams

## How It Works

1. Bootstraps the latest compacted book-state and reference-state topics.
2. Groups option books by currency and expiry.
3. Uses the expiry reference price as the forward input for Black implied volatility.
4. Adjusts option prices for fees before solving vols.
5. Publishes full state records and incremental delta records keyed by `CCY:EXPIRY:STRIKE`.

Current reference logic:

- Book prices come from `quotes.book_state.deribit`
- Forward and mark reference come from `quotes.reference_state.deribit`
- Current vols use the exact expiry reference mark
- `smile_atm` currently matches that same expiry reference mark

## Output Schema

`quotes.vol_state.deribit` keys are shaped like:

```text
BTC:2026-05-15:65000
```

Example value:

```json
{
  "exchange": "deribit",
  "ccy": "BTC",
  "expiry": "2026-05-15",
  "strike": 65000.0,
  "forward": 78749.56,
  "vol_reference_price": 78749.56,
  "best_bid_vol": 45.12,
  "best_ask_vol": 46.34,
  "bids": [
    {
      "side": "bid",
      "instrument": "BTC-15MAY26-65000-P",
      "option_type": "P",
      "price": 0.0006,
      "adjusted_price": 0.000525,
      "size": 1.5,
      "vol": 45.12
    }
  ],
  "asks": []
}
```

## Configuration

Core environment variables:

- `BOOK_STATE_TOPIC` default `quotes.book_state.deribit`
- `REFERENCE_STATE_TOPIC` default `quotes.reference_state.deribit`
- `VOL_STATE_TOPIC` default `quotes.vol_state.deribit`
- `VOL_DELTA_TOPIC` default `quotes.vol_delta.deribit`
- `VOL_EXCHANGE` default `deribit`
- `VOL_CCY` optional shard such as `BTC` or `ETH`
- `VOL_DEPTH` default `5`
- `VOL_FEE_RATE` default `0.03`
- `VOL_FEE_CAP` default `12.5`
- `VOL_BUILDER_GROUP_ID` defaults from exchange and optional currency shard

## Sharding

The service can run as a full Deribit builder or as an exchange/currency shard.

Example shard:

```text
VOL_EXCHANGE=deribit
VOL_CCY=BTC
VOL_BUILDER_GROUP_ID=vol_builder.deribit.BTC
```

Use one deployment per `exchange + currency` pair. Each shard filters input state to its slice and publishes only that slice.

## Run Locally

```bash
pdm install
pdm run setup-topics
pdm run vol-feed
```

Override Kafka if needed:

```bash
KAFKA_BOOTSTRAP_SERVERS=your-kafka-bootstrap-host:9092 pdm run vol-feed
```

## Docker

```bash
docker build -t deribit-vol-feed .
docker run --rm \
  -e KAFKA_BOOTSTRAP_SERVERS=your-kafka-bootstrap-host:9092 \
  deribit-vol-feed
```

## Kubernetes

The `k8s/` manifests are example manifests. Replace the placeholder namespace, image, and Kafka bootstrap settings with values for your own environment before applying them.

```bash
kubectl apply -k k8s
kubectl logs -n your-namespace deploy/deribit-vol-feed -f
```

## CI/CD

`bitbucket-pipelines.yml` runs tests on pull requests. On `main`, it tests, builds the Docker image, pushes it to ECR, and applies the Kubernetes manifests to EKS.

Required Bitbucket variables:

- `AWS_ACCESS_KEY_ID`
- `AWS_SECRET_ACCESS_KEY`
- `AWS_DEFAULT_REGION`
- `AWS_EKS_CLUSTER_NAME`
- `ECR_REPOSITORY_URI`

Published image repository:

```text
${ECR_REPOSITORY_URI}
```
