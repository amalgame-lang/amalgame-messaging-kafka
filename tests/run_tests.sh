#!/bin/bash
# ─────────────────────────────────────────────────────
#  amalgame-messaging-kafka — Test Runner
#  Usage: ./tests/run_tests.sh [/path/to/amc]
#
#  Double-gated:
#    1. librdkafka-dev installed (header probe via gcc -E)
#    2. Kafka broker reachable at $KAFKA_BROKERS first host:port
#       (default 127.0.0.1:9092)
#
#  Start a broker locally (KRaft mode, no Zookeeper):
#    docker run --rm -d --name kafkatest -p 9092:9092 bitnami/kafka:latest
#  Then export KAFKA_BROKERS=127.0.0.1:9092
# ─────────────────────────────────────────────────────

set -u

if [ $# -ge 1 ]; then
    AMC="$1"
elif [ -n "${AMC:-}" ]; then
    :
elif command -v amc >/dev/null 2>&1; then
    AMC="$(command -v amc)"
else
    echo "ERROR: amc not found." >&2
    exit 2
fi

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PKG_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
PKG_RUNTIME="$PKG_ROOT/runtime"

AMC_DIR="$(cd "$(dirname "$AMC")" && pwd)"
if [ -d "$AMC_DIR/runtime" ]; then
    AMC_RUNTIME="$AMC_DIR/runtime"
elif [ -d "$AMC_DIR/../share/amalgame/runtime" ]; then
    AMC_RUNTIME="$AMC_DIR/../share/amalgame/runtime"
elif [ -n "${AMC_RUNTIME:-}" ]; then
    :
else
    echo "ERROR: amc runtime/ not found. Set AMC_RUNTIME=..." >&2
    exit 2
fi

BUILD_DIR="$(mktemp -d -t akfk-XXXXXX)"
trap 'rm -rf "$BUILD_DIR"' EXIT
PROJ_DIR="$BUILD_DIR/proj"
mkdir -p "$PROJ_DIR"

GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[0;33m'
NC='\033[0m'
PASS=0; FAIL=0; SKIP=0

echo ""
echo "════════════════════════════════════════════"
echo "  amalgame-messaging-kafka — Tests"
echo "════════════════════════════════════════════"
echo "  amc:     $AMC ($("$AMC" --version 2>&1 | head -1))"
echo "  runtime: $AMC_RUNTIME"
echo ""

# ── Gate 1 : librdkafka-dev present? ────────────────
echo "── Probing librdkafka ──────────────────────"
RDK_OK=0
echo "#include <librdkafka/rdkafka.h>" > "$BUILD_DIR/_inc.c"
if gcc -E "$BUILD_DIR/_inc.c" >/dev/null 2>&1; then
    RDK_OK=1
    echo "  librdkafka/rdkafka.h: found"
else
    echo "  librdkafka/rdkafka.h: NOT FOUND (install librdkafka-dev / librdkafka-devel)"
fi
echo ""

# ── Gate 2 : Kafka broker reachable? ────────────────
KAFKA_BROKERS="${KAFKA_BROKERS:-127.0.0.1:9092}"
KAFKA_HOST=$(echo "$KAFKA_BROKERS" | sed 's/:.*//;s/,.*//')
KAFKA_PORT=$(echo "$KAFKA_BROKERS" | sed 's/.*://;s/,.*//')
[ -z "$KAFKA_PORT" ] && KAFKA_PORT=9092
KFK_OK=0
if (echo > /dev/tcp/$KAFKA_HOST/$KAFKA_PORT) 2>/dev/null; then
    KFK_OK=1
    echo "  kafka:           reachable at $KAFKA_HOST:$KAFKA_PORT"
else
    echo "  kafka:           NOT reachable at $KAFKA_HOST:$KAFKA_PORT"
fi
echo ""

# ── Stage fake cache for the test fixture ───────────
FAKE_CACHE="$BUILD_DIR/cache"
PKG_GIT="github.com/amalgame-lang/amalgame-messaging-kafka"
PKG_TAG="${PKG_TAG:-v0.1.0}"
FAKE_SHA="deadbeefcafebabe0000000000000000000000ab"
SHORT_SHA="${FAKE_SHA:0:8}"
PKG_CACHE_DIR="$FAKE_CACHE/$PKG_GIT/${PKG_TAG}_${SHORT_SHA}"

mkdir -p "$(dirname "$PKG_CACHE_DIR")"
rm -rf "$PKG_CACHE_DIR"
ln -s "$PKG_ROOT" "$PKG_CACHE_DIR"

cat > "$PROJ_DIR/amalgame.lock" <<EOF
[[package]]
name = "amalgame-messaging-kafka"
git  = "$PKG_GIT"
tag  = "$PKG_TAG"
rev  = "$FAKE_SHA"
EOF

export AMALGAME_PACKAGES_DIR="$FAKE_CACHE"

run_test() {
    local name="$1"
    local expected="$2"
    printf "  %-40s" "$name"
    if [ "$RDK_OK" = "0" ]; then
        echo -e "${YELLOW}SKIP${NC} (librdkafka-dev not installed)"
        SKIP=$((SKIP + 1)); return
    fi
    if [ "$KFK_OK" = "0" ]; then
        echo -e "${YELLOW}SKIP${NC} (no kafka at $KAFKA_HOST:$KAFKA_PORT)"
        SKIP=$((SKIP + 1)); return
    fi
    cp "$SCRIPT_DIR/stdlib_kafka.am" "$PROJ_DIR/test.am"
    local out_base="$PROJ_DIR/test"
    local out
    out=$(cd "$PROJ_DIR" && "$AMC" -o test test.am 2>&1)
    if [ $? -ne 0 ]; then
        echo -e "${RED}FAIL${NC} (amc)"; echo "$out" | head -3 | sed 's/^/    /'
        FAIL=$((FAIL + 1)); return
    fi
    if [ ! -f "$out_base.c" ]; then
        echo -e "${RED}FAIL${NC} (no .c)"; FAIL=$((FAIL + 1)); return
    fi
    gcc -O2 -w \
        -I"$AMC_RUNTIME" -I"$PKG_RUNTIME" \
        "$out_base.c" \
        -lgc -lm -lcurl -ldl -lpthread -lrdkafka \
        -o "$out_base" 2>"$BUILD_DIR/link.log"
    if [ ! -x "$out_base" ]; then
        echo -e "${RED}FAIL${NC} (gcc link)"
        cat "$BUILD_DIR/link.log" | head -3 | sed 's/^/    /'
        FAIL=$((FAIL + 1)); return
    fi
    local run_output
    run_output=$("$out_base" 2>&1)
    if echo "$run_output" | grep -qF "$expected"; then
        echo -e "${GREEN}PASS${NC}"; PASS=$((PASS + 1))
    else
        echo -e "${RED}FAIL${NC}"
        echo "    expected: $expected"
        echo "    got:      $(echo "$run_output" | head -3 | tr '\n' '|')"
        FAIL=$((FAIL + 1))
    fi
}

echo "── Kafka ───────────────────────────────────"
run_test "ProducerNew"                 "[PASS] ProducerNew"
run_test "Send 3 records"              "[PASS] Send 3 records"
run_test "Flush"                       "[PASS] Flush"
run_test "ProducerClose"               "[PASS] ProducerClose"
run_test "ConsumerNew"                 "[PASS] ConsumerNew"
run_test "Subscribe"                   "[PASS] Subscribe"
run_test "Poll collected 3 records"    "[PASS] Poll collected 3 records"
run_test "CommitSync"                  "[PASS] CommitSync"
run_test "Last record metadata sane"   "[PASS] Last record metadata sane"
run_test "ConsumerClose"               "[PASS] ConsumerClose"

echo ""
echo "────────────────────────────────────────────"
echo -e "  ${GREEN}PASS: $PASS${NC}  |  ${RED}FAIL: $FAIL${NC}  |  ${YELLOW}SKIP: $SKIP${NC}"
echo "────────────────────────────────────────────"
echo ""

[ $FAIL -eq 0 ] && exit 0 || exit 1
