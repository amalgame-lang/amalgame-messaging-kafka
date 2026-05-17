/*
 * Amalgame Standard Library — Amalgame.Messaging.Kafka
 * Copyright (c) 2026 Bastien MOUGET
 * https://github.com/amalgame-lang/Amalgame
 *
 * Apache Kafka binding — dynamic-linked to librdkafka, the de-
 * facto C client. Works against any Kafka-protocol-compatible
 * broker (Apache Kafka, Confluent Platform, Redpanda, Aiven).
 *
 * Surface (v1):
 *   ── Producer ──
 *   AmalgameKafkaProducer* ProducerNew(brokers)
 *   void                   ProducerClose(p)
 *   code_string            ProducerLastError(p)
 *   code_bool              Send(p, topic, key, value, partition)
 *                            partition = -1 → librdkafka auto-hashes the key
 *                            key = "" → no key (round-robin partitioning)
 *   code_bool              Flush(p, timeout_ms)
 *
 *   ── Consumer ──
 *   AmalgameKafkaConsumer* ConsumerNew(brokers, groupId)
 *   void                   ConsumerClose(c)
 *   code_string            ConsumerLastError(c)
 *   code_bool              Subscribe(c, topic)        // single topic in v1
 *   code_bool              Poll(c, timeout_ms)        // true if msg received
 *   code_string            LastTopic(c)
 *   code_string            LastKey(c)
 *   code_string            LastValue(c)
 *   i64                    LastPartition(c)
 *   i64                    LastOffset(c)
 *   code_bool              CommitSync(c)              // commit Poll's offset
 *
 * Threading: librdkafka spawns its own background threads for
 * network I/O internally. Our handles are single-owner from the
 * Amalgame side — wrap them in a Mutex if you need cross-thread
 * Send/Poll. (Most apps just use one producer + one consumer
 * per process, both single-threaded at the AM level.)
 *
 * Memory: every handle is GC_MALLOC'd. The GC finalizer destroys
 * the underlying rd_kafka_t (which closes the broker connection
 * + joins librdkafka's background threads) so a leaked handle
 * still releases the network resource eventually.
 *
 * NULL semantics: key/value strings of "" map to Kafka NULL on
 * the wire — most user-visible APIs treat empty + NULL the same,
 * so this conflation is rarely surprising. v2 may expose
 * separate SendBytes/SendNull entry points for callers that
 * care.
 *
 * Out of scope (v2): multi-topic Subscribe in one call, async
 * CommitAsync, manual partition assignment, transactions,
 * exactly-once semantics, Admin API (CreateTopics etc.),
 * record headers, custom partitioner functions, Schema Registry.
 */

#ifndef AMALGAME_MESSAGING_KAFKA_H
#define AMALGAME_MESSAGING_KAFKA_H

#include "_runtime.h"
#include "Amalgame_Collections.h"
#include <librdkafka/rdkafka.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct AmalgameKafkaProducer {
    rd_kafka_t* rk;              /* librdkafka handle (PRODUCER) */
    char*       last_error;       /* GC-strdup'd, or NULL */
} AmalgameKafkaProducer;

typedef struct AmalgameKafkaConsumer {
    rd_kafka_t* rk;               /* librdkafka handle (CONSUMER) */
    char*       last_error;
    char*       last_topic;       /* most recent Poll'd record */
    char*       last_key;
    char*       last_value;
    i64         last_partition;
    i64         last_offset;
    /* Hold on to the last message so CommitSync can pass it to
     * rd_kafka_commit_message; freed on next Poll or on Close. */
    rd_kafka_message_t* last_msg;
} AmalgameKafkaConsumer;

/* ── Helpers ────────────────────────────────────────── */

static inline code_string _amkfk_str_dup(const char* s) {
    if (!s) return NULL;
    size_t n = strlen(s);
    char* p = (char*) code_alloc(n + 1);
    memcpy(p, s, n + 1);
    return p;
}

static inline code_string _amkfk_bytes_dup(const void* data, size_t n) {
    if (!data || n == 0) return _amkfk_str_dup("");
    char* p = (char*) code_alloc(n + 1);
    memcpy(p, data, n);
    p[n] = '\0';
    return p;
}

/* ── Producer ──────────────────────────────────────── */

static void _amkfk_prod_finalize(void* obj, void* cd) {
    (void) cd;
    AmalgameKafkaProducer* p = (AmalgameKafkaProducer*) obj;
    if (p && p->rk) {
        rd_kafka_flush(p->rk, 1000);   /* best-effort drain */
        rd_kafka_destroy(p->rk);
        p->rk = NULL;
    }
}

static inline AmalgameKafkaProducer* Amalgame_Messaging_Kafka_ProducerNew(
        code_string brokers) {
    AmalgameKafkaProducer* p =
        (AmalgameKafkaProducer*) GC_MALLOC(sizeof(AmalgameKafkaProducer));
    p->rk         = NULL;
    p->last_error = NULL;
    GC_register_finalizer(p, _amkfk_prod_finalize, NULL, NULL, NULL);

    if (!brokers || !*brokers) {
        p->last_error = _amkfk_str_dup("ProducerNew: brokers list is empty");
        return p;
    }
    char errstr[512];
    rd_kafka_conf_t* conf = rd_kafka_conf_new();
    if (rd_kafka_conf_set(conf, "bootstrap.servers", brokers, errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
        p->last_error = _amkfk_str_dup(errstr);
        rd_kafka_conf_destroy(conf);
        return p;
    }
    /* Default linger.ms=5 gives reasonable batching for small
     * payloads. Users wanting low-latency-no-batch should
     * tune via env later (v2 exposes a SetConfig hook). */
    rd_kafka_t* rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr));
    if (!rk) {
        p->last_error = _amkfk_str_dup(errstr);
        return p;
    }
    p->rk = rk;
    return p;
}

static inline void Amalgame_Messaging_Kafka_ProducerClose(AmalgameKafkaProducer* p) {
    if (!p || !p->rk) return;
    rd_kafka_flush(p->rk, 5000);
    rd_kafka_destroy(p->rk);
    p->rk = NULL;
}

static inline code_string Amalgame_Messaging_Kafka_ProducerLastError(AmalgameKafkaProducer* p) {
    if (!p || !p->last_error) return (code_string) "";
    return p->last_error;
}

/* partition = -1 → RD_KAFKA_PARTITION_UA (let librdkafka pick).
 * key = "" → treated as NULL (no key, round-robin partitioning). */
static inline code_bool Amalgame_Messaging_Kafka_Send(
        AmalgameKafkaProducer* p, code_string topic,
        code_string key, code_string value, i64 partition) {
    if (!p || !p->rk) { if (p) p->last_error = _amkfk_str_dup("producer not open"); return 0; }
    if (!topic) { p->last_error = _amkfk_str_dup("Send: null topic"); return 0; }

    int32_t part = (partition < 0) ? RD_KAFKA_PARTITION_UA : (int32_t) partition;
    int has_key = (key && *key) ? 1 : 0;
    int has_val = (value && *value) ? 1 : 0;

    /* rd_kafka_producev's variadic args: RD_KAFKA_V_TOPIC,
     * RD_KAFKA_V_PARTITION, RD_KAFKA_V_KEY, RD_KAFKA_V_VALUE,
     * RD_KAFKA_V_MSGFLAGS (RD_KAFKA_MSG_F_COPY so librdkafka
     * copies our buffers and we can free them right after),
     * RD_KAFKA_V_END. */
    rd_kafka_resp_err_t err = rd_kafka_producev(
        p->rk,
        RD_KAFKA_V_TOPIC(topic),
        RD_KAFKA_V_PARTITION(part),
        RD_KAFKA_V_KEY(has_key ? (const void*) key : NULL, has_key ? strlen(key) : 0),
        RD_KAFKA_V_VALUE(has_val ? (void*) value : NULL, has_val ? strlen(value) : 0),
        RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY),
        RD_KAFKA_V_END);
    if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        p->last_error = _amkfk_str_dup(rd_kafka_err2str(err));
        return 0;
    }
    /* Poll the producer (timeout=0) to serve delivery reports
     * — keeps internal queues from backing up when the user
     * Sends in a tight loop without ever Flushing. */
    rd_kafka_poll(p->rk, 0);
    p->last_error = _amkfk_str_dup("");
    return 1;
}

/* Wait for every in-flight produce to either succeed or fail.
 * Returns true if everything flushed within timeout_ms. */
static inline code_bool Amalgame_Messaging_Kafka_Flush(
        AmalgameKafkaProducer* p, i64 timeout_ms) {
    if (!p || !p->rk) return 0;
    rd_kafka_resp_err_t err = rd_kafka_flush(p->rk, (int) timeout_ms);
    if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        p->last_error = _amkfk_str_dup(rd_kafka_err2str(err));
        return 0;
    }
    p->last_error = _amkfk_str_dup("");
    return 1;
}

/* ── Consumer ──────────────────────────────────────── */

static void _amkfk_cons_finalize(void* obj, void* cd) {
    (void) cd;
    AmalgameKafkaConsumer* c = (AmalgameKafkaConsumer*) obj;
    if (c) {
        if (c->last_msg) { rd_kafka_message_destroy(c->last_msg); c->last_msg = NULL; }
        if (c->rk) {
            rd_kafka_consumer_close(c->rk);
            rd_kafka_destroy(c->rk);
            c->rk = NULL;
        }
    }
}

static inline AmalgameKafkaConsumer* Amalgame_Messaging_Kafka_ConsumerNew(
        code_string brokers, code_string groupId) {
    AmalgameKafkaConsumer* c =
        (AmalgameKafkaConsumer*) GC_MALLOC(sizeof(AmalgameKafkaConsumer));
    c->rk             = NULL;
    c->last_error     = NULL;
    c->last_topic     = (char*) "";
    c->last_key       = (char*) "";
    c->last_value     = (char*) "";
    c->last_partition = -1;
    c->last_offset    = -1;
    c->last_msg       = NULL;
    GC_register_finalizer(c, _amkfk_cons_finalize, NULL, NULL, NULL);

    if (!brokers || !*brokers) {
        c->last_error = _amkfk_str_dup("ConsumerNew: brokers list is empty");
        return c;
    }
    if (!groupId || !*groupId) {
        c->last_error = _amkfk_str_dup("ConsumerNew: groupId is empty");
        return c;
    }

    char errstr[512];
    rd_kafka_conf_t* conf = rd_kafka_conf_new();

    if (rd_kafka_conf_set(conf, "bootstrap.servers", brokers, errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
        c->last_error = _amkfk_str_dup(errstr); rd_kafka_conf_destroy(conf); return c;
    }
    if (rd_kafka_conf_set(conf, "group.id", groupId, errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
        c->last_error = _amkfk_str_dup(errstr); rd_kafka_conf_destroy(conf); return c;
    }
    /* auto.offset.reset=earliest: a fresh group sees historical
     * data from the start of each topic; matches the "I just
     * want everything that's been produced" expectation most
     * test scripts and small apps have. Production apps wanting
     * "only new" behaviour can subscribe at offset latest by
     * tuning this in v2's SetConfig. */
    if (rd_kafka_conf_set(conf, "auto.offset.reset", "earliest", errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
        c->last_error = _amkfk_str_dup(errstr); rd_kafka_conf_destroy(conf); return c;
    }
    /* enable.auto.commit=false: caller drives commits via
     * CommitSync. Auto-commit makes "at-least-once" semantics
     * surprising under crashes. */
    if (rd_kafka_conf_set(conf, "enable.auto.commit", "false", errstr, sizeof(errstr)) != RD_KAFKA_CONF_OK) {
        c->last_error = _amkfk_str_dup(errstr); rd_kafka_conf_destroy(conf); return c;
    }

    rd_kafka_t* rk = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr, sizeof(errstr));
    if (!rk) {
        c->last_error = _amkfk_str_dup(errstr);
        return c;
    }
    /* Forward partition messages to the consumer's main queue
     * so consumer_poll sees everything (vs librdkafka's default
     * per-partition queues). */
    rd_kafka_poll_set_consumer(rk);
    c->rk = rk;
    return c;
}

static inline void Amalgame_Messaging_Kafka_ConsumerClose(AmalgameKafkaConsumer* c) {
    if (!c) return;
    if (c->last_msg) { rd_kafka_message_destroy(c->last_msg); c->last_msg = NULL; }
    if (c->rk) {
        rd_kafka_consumer_close(c->rk);
        rd_kafka_destroy(c->rk);
        c->rk = NULL;
    }
}

static inline code_string Amalgame_Messaging_Kafka_ConsumerLastError(AmalgameKafkaConsumer* c) {
    if (!c || !c->last_error) return (code_string) "";
    return c->last_error;
}

/* Single-topic Subscribe for v1. Internally builds a
 * partition list with the topic name and partition wildcard
 * (-1 = all). Multi-topic in one call lands in v2. */
static inline code_bool Amalgame_Messaging_Kafka_Subscribe(
        AmalgameKafkaConsumer* c, code_string topic) {
    if (!c || !c->rk) { if (c) c->last_error = _amkfk_str_dup("consumer not open"); return 0; }
    if (!topic) { c->last_error = _amkfk_str_dup("Subscribe: null topic"); return 0; }

    rd_kafka_topic_partition_list_t* tpl = rd_kafka_topic_partition_list_new(1);
    rd_kafka_topic_partition_list_add(tpl, topic, RD_KAFKA_PARTITION_UA);
    rd_kafka_resp_err_t err = rd_kafka_subscribe(c->rk, tpl);
    rd_kafka_topic_partition_list_destroy(tpl);
    if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        c->last_error = _amkfk_str_dup(rd_kafka_err2str(err));
        return 0;
    }
    c->last_error = _amkfk_str_dup("");
    return 1;
}

/* Block for up to timeout_ms waiting for a single record.
 * Returns true on a message; false on timeout, EOF, or error.
 * On a real error (not just timeout), last_error is set. */
static inline code_bool Amalgame_Messaging_Kafka_Poll(
        AmalgameKafkaConsumer* c, i64 timeout_ms) {
    if (!c || !c->rk) { if (c) c->last_error = _amkfk_str_dup("consumer not open"); return 0; }

    /* Free the previous message before grabbing the next so the
     * librdkafka allocator can reclaim it. */
    if (c->last_msg) {
        rd_kafka_message_destroy(c->last_msg);
        c->last_msg = NULL;
    }

    rd_kafka_message_t* msg = rd_kafka_consumer_poll(c->rk, (int) timeout_ms);
    if (!msg) {
        /* Timeout — not an error, just no message yet. */
        return 0;
    }
    if (msg->err) {
        /* Partition EOF is informational, not an error. */
        if (msg->err == RD_KAFKA_RESP_ERR__PARTITION_EOF) {
            rd_kafka_message_destroy(msg);
            return 0;
        }
        c->last_error = _amkfk_str_dup(rd_kafka_err2str(msg->err));
        rd_kafka_message_destroy(msg);
        return 0;
    }
    /* Stash the message so CommitSync can refer to it. */
    c->last_msg       = msg;
    c->last_topic     = (char*) _amkfk_str_dup(rd_kafka_topic_name(msg->rkt));
    c->last_key       = (char*) _amkfk_bytes_dup(msg->key, msg->key_len);
    c->last_value     = (char*) _amkfk_bytes_dup(msg->payload, msg->len);
    c->last_partition = (i64) msg->partition;
    c->last_offset    = (i64) msg->offset;
    c->last_error     = _amkfk_str_dup("");
    return 1;
}

static inline code_string Amalgame_Messaging_Kafka_LastTopic(AmalgameKafkaConsumer* c) {
    if (!c || !c->last_topic) return (code_string) "";
    return c->last_topic;
}
static inline code_string Amalgame_Messaging_Kafka_LastKey(AmalgameKafkaConsumer* c) {
    if (!c || !c->last_key) return (code_string) "";
    return c->last_key;
}
static inline code_string Amalgame_Messaging_Kafka_LastValue(AmalgameKafkaConsumer* c) {
    if (!c || !c->last_value) return (code_string) "";
    return c->last_value;
}
static inline i64 Amalgame_Messaging_Kafka_LastPartition(AmalgameKafkaConsumer* c) {
    return c ? c->last_partition : -1;
}
static inline i64 Amalgame_Messaging_Kafka_LastOffset(AmalgameKafkaConsumer* c) {
    return c ? c->last_offset : -1;
}

/* Sync-commit the offset of the last-Poll'd message. Returns
 * false if nothing's been polled yet, or on broker error. */
static inline code_bool Amalgame_Messaging_Kafka_CommitSync(AmalgameKafkaConsumer* c) {
    if (!c || !c->rk) { if (c) c->last_error = _amkfk_str_dup("consumer not open"); return 0; }
    if (!c->last_msg) { c->last_error = _amkfk_str_dup("CommitSync: nothing to commit (call Poll first)"); return 0; }
    rd_kafka_resp_err_t err = rd_kafka_commit_message(c->rk, c->last_msg, 0 /* sync */);
    if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        c->last_error = _amkfk_str_dup(rd_kafka_err2str(err));
        return 0;
    }
    c->last_error = _amkfk_str_dup("");
    return 1;
}

#endif /* AMALGAME_MESSAGING_KAFKA_H */
