# NOTICE — amalgame-messaging-kafka

## Authorship

Copyright 2026 Bastien Mouget. Original work — see
`runtime/Amalgame_Messaging_Kafka.h`.

Part of the Amalgame ecosystem
([github.com/amalgame-lang/Amalgame](https://github.com/amalgame-lang/Amalgame)).
External contributions are paused at the ecosystem level; see the
main repo's `CONTRIBUTING.md` for the policy.

AI tools (Anthropic Claude) were used during development. Per
the project's authorship policy, AI is treated as a tool, not a
co-author at law.

## Licence

Apache License 2.0. See `LICENSE` for the full text.

## Third-party content

**None vendored.** This package binds to librdkafka, the de-facto
C client for the Apache Kafka wire protocol. librdkafka is
provided by the user's operating system at compile time (via
`librdkafka-dev` / `librdkafka-devel` / `librdkafka`) and at
run time (via `librdkafka1` / `librdkafka.so` / `librdkafka.dylib`).

### librdkafka — Magnus Edenhill / Confluent Inc.

Distributed under the [BSD 2-Clause License](https://github.com/confluentinc/librdkafka/blob/master/LICENSE)
— a permissive licence directly compatible with Apache-2.0
redistribution.

> The librdkafka project is licensed under the 2-clause BSD
> license. — librdkafka README

This package does not include or redistribute any librdkafka
code; users obtain it independently from their OS package
manager or from confluent.io.

## Trademarks

"Apache Kafka" and "Apache" are trademarks of the Apache Software
Foundation. "Confluent" is a trademark of Confluent Inc.
"Redpanda" is a trademark of Redpanda Data Inc.

This repository uses these names solely to identify the protocol
and the broker implementations the package binds to. No
trademark claim is asserted.
