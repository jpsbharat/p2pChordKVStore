#!/usr/bin/env sh
# ---------------------------------------------------------------------------------------------------------------
# Starts p2pChordKVStore instances described by a cluster config file (see config/cluster.properties).
#
#   bin/chord.sh <config-file>                cluster mode: start every instance of the config whose host is this
#                                             machine, each in its own JVM, and supervise them (Ctrl+C stops all)
#   bin/chord.sh <config-file> <instance-id>  start a single instance (e.g. one per machine of a multi-host cluster)
#
# Environment (optional):
#   JAVA_HOME        JDK/JRE to use (default: java on the PATH); Java 17+ required
#   JAVA_OPTS        extra options for the launched JVM
#   CHORD_CLASSPATH  jar or classes directory to run (default: target/p2pChordKVStore-*.jar, else target/classes)
# ---------------------------------------------------------------------------------------------------------------
set -eu

usage() {
    if [ "${1:-2}" -eq 0 ]; then
        sed -n '3,12p' "$0" | sed 's/^# \{0,1\}//'
    else
        sed -n '3,12p' "$0" | sed 's/^# \{0,1\}//' >&2
    fi
    exit "${1:-2}"
}

case "${1:-}" in
    -h|--help) usage 0 ;;
    "") usage 2 ;;
esac
[ $# -le 2 ] || usage 2

CONFIG=$1
if [ ! -f "$CONFIG" ]; then
    echo "error: config file not found: $CONFIG" >&2
    exit 2
fi

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
PROJECT_DIR=$(dirname -- "$SCRIPT_DIR")

CP=${CHORD_CLASSPATH:-}
if [ -z "$CP" ]; then
    for jar in "$PROJECT_DIR"/target/p2pChordKVStore-*.jar; do
        if [ -f "$jar" ]; then CP=$jar; fi
    done
fi
if [ -z "$CP" ] && [ -d "$PROJECT_DIR/target/classes" ]; then
    CP=$PROJECT_DIR/target/classes
fi
if [ -z "$CP" ]; then
    echo "error: no build found under $PROJECT_DIR/target - run 'mvn package' first" >&2
    exit 2
fi

if [ -n "${JAVA_HOME:-}" ]; then
    JAVA=$JAVA_HOME/bin/java
else
    JAVA=java
fi

# shellcheck disable=SC2086  # JAVA_OPTS is intentionally word-split
if [ $# -eq 2 ]; then
    exec "$JAVA" ${JAVA_OPTS:-} -cp "$CP" com.p2p.chord.Application node --config "$CONFIG" --id "$2"
else
    exec "$JAVA" ${JAVA_OPTS:-} -cp "$CP" com.p2p.chord.Application cluster --config "$CONFIG"
fi
