# crypto-market-data-pipeline

[![tests](https://github.com/vahid-01/crypto-market-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/vahid-01/crypto-market-data-pipeline/actions/workflows/ci.yml)

Real-time order-book and trade pipeline for crypto exchanges, in Kotlin.
It connects to exchange WebSockets, turns each exchange's depth feed into a
verified gap-free stream, publishes it to Kafka as protobuf, rebuilds the order
books on the consumer side, and serves them over gRPC.

```mermaid
flowchart LR
    B[Binance WS + REST] --> I
    Y[Bybit WS] --> I
    subgraph ingest
        I[normalise] --> S[BookSynchronizer<br/>sequence check, resync]
    end
    S -->|protobuf, keyed by instrument| K[(Kafka)]
    K --> BB
    subgraph serve
        BB[BookBuilder<br/>order books] --> G[gRPC API]
    end
    G --> C1[GetBook]
    G --> C2[StreamTopOfBook]
    G --> C3[StreamTrades]
```

The same code also runs as one process with no Kafka (`standalone`), which is
the quickest way to try it.

## The problem this solves

An exchange does not send you an order book. It sends a stream of small
changes ("the size at 47,691.71 is now 1.5") plus, separately, a full copy of
the book. A correct local book means joining the two by sequence number, and
noticing when a change went missing, because one lost message leaves every
price after it silently wrong. Each exchange does this differently.

This project puts that logic in one place, on the ingest side, so that
everything downstream receives a stream it can simply apply:

- a full `BookSnapshot` on every (re)synchronisation and periodically,
- followed by `DepthUpdate`s that are guaranteed contiguous.

A consumer never has to call an exchange, and a consumer that starts late or
falls behind recovers on its own from the next snapshot.

## Try it

Requires JDK 21. Everything else is fetched by the Gradle wrapper.

```bash
./gradlew installDist
alias mdp=build/install/crypto-market-data-pipeline/bin/crypto-market-data-pipeline
```

Start the pipeline against two exchanges:

```bash
mdp standalone --exchanges binance,bybit --symbols BTCUSDT,ETHUSDT
```

```
binance 39 msg/s, ..., BTCUSDT[synced levels=1066/993 gaps=0] ETHUSDT[synced levels=1053/998 gaps=0]
bybit 35 msg/s, ..., BTCUSDT[synced levels=50/50 gaps=0] ETHUSDT[synced levels=50/50 gaps=0]
books 49 events/s, pipeline latency p50=0us p99=857us, gaps=0, instruments=[binance:BTCUSDT, ...]
```

In another terminal, query it over gRPC:

```bash
mdp book --exchange binance --symbol BTCUSDT --depth 3
```

```
binance:BTCUSDT  update id 104841666793
             47677.4           0.00021  ask
            47677.31           0.00011  ask
             47677.1           0.01708  ask
  ----------------------------------------
            47677.09           2.13485  bid
            47676.64            0.0107  bid
             47676.6           0.26013  bid
```

```bash
mdp top --exchange bybit --symbol ETHUSDT --count 3
```

```
bybit:ETHUSDT  bid 1450.81 x 2.946   ask 1450.82 x 0.43268   spread 0.01
bybit:ETHUSDT  bid 1450.81 x 2.946   ask 1450.82 x 2.74338   spread 0.01
bybit:ETHUSDT  bid 1450.81 x 2.946   ask 1450.82 x 2.84138   spread 0.01
```

Both outputs above are from a real run.

### With Kafka

```bash
docker compose up -d
mdp ingest --exchanges binance,bybit --symbols BTCUSDT,ETHUSDT --kafka localhost:9092
mdp serve  --kafka localhost:9092 --port 9090
```

`ingest` and `serve` are independent processes. Any number of `serve`
instances, or any other consumer, can read the topic.

### Behind a proxy

`HTTPS_PROXY` / `HTTP_PROXY` are honoured for exchange connections, REST and
WebSocket alike (HTTP proxies only).

## Design decisions

**Synchronisation is a pure state machine.**
[`BookSynchronizer`](src/main/kotlin/io/github/vahid01/mdp/sync/BookSynchronizer.kt)
does no I/O and owns no threads: it is handed updates and snapshots and calls
back. The whole join-and-resync protocol is therefore unit-tested without a
network, including stale snapshots and mid-stream gaps.

**One writer per connection, no locks.** The socket callback, REST responses
and timers only post messages to a channel. A single coroutine drains it and
owns all the state.

**Fixed-point prices.** Exchanges send decimals as strings. They are parsed
straight into 64-bit integers with 8 decimal places
([`FixedPoint`](src/main/kotlin/io/github/vahid01/mdp/FixedPoint.kt)) and stay
integers through Kafka and gRPC. No value ever passes through a `double`, so
prices are exact and safe to use as keys.

**Array-backed book with the best price at the tail.**
[`BookSide`](src/main/kotlin/io/github/vahid01/mdp/book/BookSide.kt) keeps
levels in two sorted primitive arrays, ordered so the best price is last.
Almost every update lands near the best price, so an insert shifts a few
elements rather than the whole side, and nothing is allocated per update. It is
checked against a `TreeMap` over 200,000 random updates.

**One schema for the wire and the API.**
[`marketdata.proto`](src/main/proto/marketdata.proto) defines both the Kafka
payload and the gRPC messages.

**Kafka records are keyed by instrument**, which pins each instrument to one
partition and so preserves the order a book depends on. The producer is
idempotent, so retries cannot reorder.

**The book builder does not join a consumer group.** It is a stateful reader,
not a worker sharing load: it assigns itself every partition, starts at the
end, and waits for each instrument's next snapshot.

**Record and replay.** `mdp record` saves the exact raw inputs a feed saw, in
arrival order. Tests and the benchmark replay that file, so they exercise the
real wire format and are deterministic.

## gRPC API

```proto
service MarketData {
  rpc GetBook(BookRequest) returns (BookSnapshot);
  rpc StreamTopOfBook(InstrumentRequest) returns (stream TopOfBook);
  rpc StreamTrades(InstrumentRequest) returns (stream Trade);
}
```

`StreamTopOfBook` conflates: a slow client receives the latest quote, not a
backlog. Prices and sizes are integers scaled by 10^8.

## Benchmark

```bash
mdp bench
```

Replays [60 seconds of recorded Binance BTCUSDT input](samples/) through each
stage on one thread, with no network and no Kafka:

| Stage | What it does | Throughput | p50 | p99 | p99.9 |
|---|---|---|---|---|---|
| ingest | JSON frame → parse → sequence check → apply → event | 211,000 msg/s | 1.8 µs | 34 µs | 90 µs |
| encode | event → protobuf bytes | 829,000 msg/s | 0.3 µs | 7 µs | 28 µs |
| consume | protobuf bytes → event → apply to book | 381,000 msg/s | 0.6 µs | 22 µs | 56 µs |

Measured on an Intel Core i7-14650HX, Windows, JDK 21, after 5 warm-up passes.
Read these as an order of magnitude, not a guarantee: the sample is small
(1,795 frames, 15,471 level changes per pass), the timer resolution on Windows
is about 0.1 µs, and the run is not pinned to a core. A live BTCUSDT feed
delivers a few dozen messages per second, so the headroom is several thousand
times the real load. JSON parsing dominates the ingest stage.

## Tests

```bash
./gradlew test
```

| Suite | Covers |
|---|---|
| `FixedPointTest` | exact decimal parsing, overflow, rejected inputs |
| `BookSideTest` | ordering, removal, equivalence with `TreeMap` under random load |
| `BookSynchronizerTest` | join at the snapshot, stale snapshot, gap and resync, duplicates |
| `BinanceReplayTest` | the recorded feed end to end; a consumer's book equals the ingestor's; a deliberately dropped frame is detected |
| `BybitCodecTest` | Bybit wire format, in-stream snapshots, taker side |
| `GrpcServiceTest` | the gRPC service over an in-process channel |
| `KafkaBusIT` | the same recording through a real Kafka broker (Testcontainers) |

`KafkaBusIT` needs Docker and is skipped without it. CI runs it and fails if it
was skipped.

## Limitations

- **Level 2 only.** Books are aggregated by price; there is no per-order data.
- **Spot markets on Binance and Bybit.** Adding an exchange means one codec and
  one feed class.
- **Bybit depth is 50 levels**, as subscribed. Binance books start from a
  1,000-level snapshot and grow from the diffs.
- **No persistence yet.** Kafka retention is the only history.
- **Exchange lag figures depend on the local clock.** They compare the
  exchange's timestamp with this machine's.
- **Sizes above about 92 billion units overflow** the fixed-point range and are
  rejected rather than wrapped.

## Roadmap

- Columnar storage of trades and book snapshots
- More exchanges (OKX, Kraken)
- Prometheus metrics
- A streaming JSON decoder for the ingest hot path

## License

MIT. See [LICENSE](LICENSE).

Market data belongs to the respective exchanges and is subject to their terms.
This project is not affiliated with Binance or Bybit.
