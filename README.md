# deribit_vol_feed

Standalone Deribit vol publisher.

This service consumes:
- `quotes.book_state.deribit`
- `quotes.reference_state.deribit`

and publishes:
- `quotes.vol_state.deribit`
- `quotes.vol_delta.deribit`

It turns the 5-deep option books from `deribit_book_feed` into per-strike bid/ask volatility ladders. Each strike row carries up to five bid vol levels and five ask vol levels, including the source instrument and option type for every level.

## Current reference logic

- Input book prices come from `quotes.book_state.deribit`
- Forward / mark reference comes from `quotes.reference_state.deribit`
- Current vols use the exact expiry reference mark from `quotes.reference_state.deribit`
- `smile_atm` is currently set to that same reference mark
- Interpolated ATM can be layered in later without changing the repo boundary

## Topics

Inputs:
- `BOOK_STATE_TOPIC` default `quotes.book_state.deribit`
- `REFERENCE_STATE_TOPIC` default `quotes.reference_state.deribit`

Outputs:
- `VOL_STATE_TOPIC` default `quotes.vol_state.deribit`
- `VOL_DELTA_TOPIC` default `quotes.vol_delta.deribit`

Useful controls:
- `VOL_EXCHANGE` default `deribit`
- `VOL_CCY` optional currency shard such as `BTC` or `ETH`
- `VOL_DEPTH` default `5`
- `VOL_FEE_RATE` default `0.03`
- `VOL_FEE_CAP` default `12.5`

## Sharding

The service can run as one full-cache builder or as explicit exchange/currency shards.

For a shard, set:

```text
VOL_EXCHANGE=deribit
VOL_CCY=BTC
VOL_BUILDER_GROUP_ID=vol_builder.deribit.BTC
```

Use one deployment per `exchange + currency` pair. Each shard joins its own Kafka consumer group, filters book/reference state to that slice, and publishes only that slice. Current output keys remain `CCY:EXPIRY:STRIKE` for consumer compatibility; use separate output topics per exchange or coordinate an exchange-prefixed key migration before combining exchanges into shared output topics.

## Message shape

`quotes.vol_state.deribit` is keyed by:

```text
BTC:2026-05-15:65000
```

The value contains:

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

## Run

```bash
pdm install
pdm run setup-topics
pdm run vol-feed
```

Override the broker if needed:

```bash
KAFKA_BOOTSTRAP_SERVERS=172.31.20.65:29092 pdm run vol-feed
```

## Docker

Build:

```bash
docker build -t deribit-vol-feed .
```

Run:

```bash
docker run --rm \
  -e KAFKA_BOOTSTRAP_SERVERS=172.31.20.65:29092 \
  deribit-vol-feed
```

## Kubernetes

The `k8s/` directory deploys the writer pods into the existing `market-data` namespace on the `market-data` EKS cluster in `eu-west-2`.

```bash
kubectl apply -k k8s
kubectl logs -n market-data deploy/deribit-vol-feed -f
```

## Bitbucket CI/CD

`bitbucket-pipelines.yml` runs tests on pull requests. On `main`, it tests, builds the Docker image, pushes it to ECR, and applies the Kubernetes manifests to EKS.

Set these Bitbucket repository or deployment variables:

- `AWS_ACCESS_KEY_ID`
- `AWS_SECRET_ACCESS_KEY` as a secured variable
- `AWS_DEFAULT_REGION=eu-west-2`
- `AWS_EKS_CLUSTER_NAME=market-data`

The pipeline publishes images to:

```text
381492115991.dkr.ecr.eu-west-2.amazonaws.com/deribit-vol-feed
```
