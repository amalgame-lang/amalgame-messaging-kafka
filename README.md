# amalgame-messaging-kafka

Apache Kafka client for [Amalgame](https://github.com/amalgame-lang/Amalgame).
Dynamic-linked to **librdkafka**, the de-facto C client (also
backs `confluent-kafka-python` / `-go` / `-java` / Rust's
`rdkafka`). Works against any Kafka-protocol-compatible broker:
Apache Kafka (with or without Zookeeper / KRaft), Confluent
Platform, **Redpanda**, Aiven Kafka, AWS MSK, etc.

Sibling of [`amalgame-messaging-mqtt`](https://github.com/amalgame-lang/amalgame-messaging-mqtt)
and [`amalgame-messaging-nats`](https://github.com/amalgame-lang/amalgame-messaging-nats);
same dynamic-link manifest pattern.

## Prerequisites

Install the librdkafka development package on your build
machine:

| OS / distro | Command |
|---|---|
| Debian / Ubuntu | `sudo apt install librdkafka-dev` |
| Fedora / RHEL / Rocky | `sudo dnf install librdkafka-devel` |
| Arch / Manjaro | `sudo pacman -S librdkafka` |
| Alpine | `apk add librdkafka-dev` |
| macOS (Homebrew) | `brew install librdkafka` |
| Windows (MSYS2) | `pacman -S mingw-w64-x86_64-librdkafka` |
| Windows (vanilla) | get from [github.com/confluentinc/librdkafka/releases](https://github.com/confluentinc/librdkafka/releases) |

On the **deploy** machine you need the runtime variant:
`librdkafka1` on Debian/Ubuntu, the same package on Fedora /
Arch / brew.

## Install

```bash
amc package add kafka                                          # via index
amc package add github.com/amalgame-lang/amalgame-messaging-kafka@v0.1.0
```

Requires **amc 0.8.19+**.

## Surface

```amalgame
import Amalgame.Messaging.Kafka

public class Demo {
    public static void Main(string[] args) {

        // ── Producer ─────────────────────────────────
        let p = Kafka.ProducerNew("127.0.0.1:9092")
        Kafka.Send(p, "events", "user-42", "{\"action\":\"login\"}", 0 - 1)
        Kafka.Send(p, "events", "user-43", "{\"action\":\"logout\"}", 0 - 1)
        Kafka.Flush(p, 5000)
        Kafka.ProducerClose(p)

        // ── Consumer ─────────────────────────────────
        let c = Kafka.ConsumerNew("127.0.0.1:9092", "demo-group")
        Kafka.Subscribe(c, "events")

        while (true) {
            if (Kafka.Poll(c, 1000)) {
                Console.WriteLine(Kafka.LastTopic(c)
                    + "[" + String_FromInt(Kafka.LastPartition(c))
                    + "@" + String_FromInt(Kafka.LastOffset(c))
                    + "] " + Kafka.LastKey(c) + " = " + Kafka.LastValue(c))
                Kafka.CommitSync(c)
            }
        }
    }
}
```

### v0.1.0 method surface

**Producer:**

| Method | Returns | Notes |
|---|---|---|
| `Kafka.ProducerNew(brokers)` | `AmalgameKafkaProducer*` | `brokers` = `"host:port"` or `"h1:p1,h2:p2"` |
| `Kafka.ProducerClose(p)` | `void` | Flushes pending msgs (5s budget) + closes |
| `Kafka.ProducerLastError(p)` | `string` | Empty on success |
| `Kafka.Send(p, topic, key, value, partition)` | `bool` | `partition=-1` → librdkafka auto-hashes the key |
| `Kafka.Flush(p, timeout_ms)` | `bool` | Waits for in-flight to drain |

**Consumer:**

| Method | Returns | Notes |
|---|---|---|
| `Kafka.ConsumerNew(brokers, groupId)` | `AmalgameKafkaConsumer*` | `auto.offset.reset=earliest`, `enable.auto.commit=false` |
| `Kafka.ConsumerClose(c)` | `void` | Closes group session + handle |
| `Kafka.ConsumerLastError(c)` | `string` | Empty on success / timeout |
| `Kafka.Subscribe(c, topic)` | `bool` | Single-topic in v1 |
| `Kafka.Poll(c, timeout_ms)` | `bool` | `true` on msg received; `false` on timeout / EOF |
| `Kafka.LastTopic / LastKey / LastValue` | `string` | |
| `Kafka.LastPartition` | `int` | |
| `Kafka.LastOffset` | `int` | |
| `Kafka.CommitSync(c)` | `bool` | Sync-commit the last polled offset |

### Default consumer config

- `auto.offset.reset=earliest` — fresh groups see historical
  data from the start of each topic. Override-able in v2's
  `SetConfig`.
- `enable.auto.commit=false` — caller drives commits via
  `CommitSync`. Auto-commit makes "at-least-once" semantics
  surprising under crashes.

## NULL semantics

Key/value strings of `""` map to **Kafka NULL** on the wire. Most
user-visible Kafka tooling treats empty and NULL identically;
this conflation is rarely surprising. v2 may expose separate
`SendBytes` / `SendNull` entry points if needed.

## Deferred to v2

- Multi-topic `Subscribe` in one call (multi-topic stripes
  across partitions need richer offset tracking)
- Async commit (`CommitAsync`) and offset callbacks
- Manual partition assignment (vs auto-balanced)
- Transactions (`init_transactions` / `begin` / `commit` / `abort`)
- Exactly-once semantics (transactional producer)
- Admin API (`CreateTopics` / `DeleteTopics` / `ListConsumerGroups`)
- Record headers (Kafka 0.11+ feature)
- Custom partitioner functions
- Schema Registry integration (Confluent-specific)
- SSL / SASL config surface (today users export the env vars
  librdkafka reads natively)

## Threading

librdkafka spawns its own background threads for network I/O.
From the Amalgame side, each `AmalgameKafkaProducer*` /
`AmalgameKafkaConsumer*` handle is single-owner — wrap in a
Mutex (from `amalgame-threading`) if you need cross-thread
Send/Poll on the same handle. Most apps use one producer + one
consumer per process, both single-threaded at the AM level.

## Tests

```bash
./tests/run_tests.sh /path/to/amc
```

Double-gated runner: both `librdkafka-dev` AND a reachable Kafka
broker at `127.0.0.1:9092` (or `$KAFKA_BROKERS`) must be
present, else every case SKIPs cleanly. Start a broker locally:

```bash
docker run --rm -d --name kafkatest -p 9092:9092 bitnami/kafka:latest
export KAFKA_BROKERS=127.0.0.1:9092
```

(`bitnami/kafka` runs in KRaft mode by default — no separate
Zookeeper container needed.)

## Licence

Apache-2.0 — see [`LICENSE`](LICENSE) and [`NOTICE.md`](NOTICE.md).
librdkafka itself is BSD-2-Clause — directly compatible.
