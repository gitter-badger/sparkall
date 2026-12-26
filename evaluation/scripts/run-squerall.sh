#!/bin/bash

##
# Script to run one or several queries on Squerall
##

# Settings
SPARK=/usr/local/spark/bin
SQUERALL_JAR=/usr/local/Squerall/squerall-1.0.0.jar

# Parameters
EXECUTOR_ADDRESS=$1; # Spark master, or Presto JDBC URL
EXECUTOR_MEMORY=$2; # Amount of memory allocated to Spark
QUERIES=$3; # A query file, or a directory of .sparql files
MAPPINGS_FILE=$4; # Path to the mappings file
CONFIG_FILE=$5; # Path to the config file
REORDER_FLAG=$6; # Flag reordering
ENGINE_FLAG=$7; # Flag s: Spark or p: Presto
RESULT_FILE=$8; # Filename where the query output will be stored

if [[ -d $QUERIES ]]; then
    files=("$QUERIES"/*.sparql)
elif [[ -f $QUERIES ]]; then
    files=("$QUERIES")
else
    echo "$QUERIES is not a valid query file or queries directory"
    exit 1
fi

if [[ $ENGINE_FLAG = "s" ]]; then
    command=("$SPARK"/spark-submit --class org.squerall.Main --driver-memory "$EXECUTOR_MEMORY" --executor-memory "$EXECUTOR_MEMORY" --master "$EXECUTOR_ADDRESS" "$SQUERALL_JAR")
elif [[ $ENGINE_FLAG = "p" ]]; then
    command=(java -cp "$SQUERALL_JAR" org.squerall.Main)
else
    echo "Unknown engine '$ENGINE_FLAG', use s for Spark or p for Presto"
    exit 1
fi

: > "$RESULT_FILE"
failures=0
for query in "${files[@]}"; do
    echo "Executing Query: $query"
    echo "$query" >> "$RESULT_FILE"

    # Clear the cache, which needs a privileged container
    sync; { echo 3 > /proc/sys/vm/drop_caches; } 2> /dev/null

    /usr/bin/time -f "time: %e (sec)" "${command[@]}" "$query" "$MAPPINGS_FILE" "$CONFIG_FILE" "$EXECUTOR_ADDRESS" "$REORDER_FLAG" "$ENGINE_FLAG" >> "$RESULT_FILE" 2>&1 || {
        echo "FAILED: $query, see $RESULT_FILE" >&2
        failures=$((failures + 1))
    }
done

[[ $failures -eq 0 ]]
