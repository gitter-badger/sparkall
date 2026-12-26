#!/bin/bash

##
# Runs the evaluation queries on Ontop, over the Presto server of a running Squerall container
# Usage: run-ontop.sh <container> [query names, e.g. Q1 Q7. All by default]
##

ONTOP=ontop/ontop:5.5.0
DRIVER=presto-jdbc-350.jar
DRIVER_URL=https://repo1.maven.org/maven2/io/prestosql/presto-jdbc/350/$DRIVER
DRIVER_SHA256=664a23e517c120c1d5a9bb88b215612b117415b9f1649bc22c48298eaf3f979b

if [[ $# -eq 0 ]]; then
    echo "Usage: $0 <container> [query names]"
    exit 1
fi
container=$1; shift
queries=("$@")
[[ $# -eq 0 ]] && queries=(Q1 Q2 Q3 Q4 Q5 Q6 Q7 Q8 Q10)

cd "$(dirname "$0")" || exit 1
mkdir -p jdbc results

[[ -f jdbc/$DRIVER ]] || curl -fsSL -o "jdbc/$DRIVER" "$DRIVER_URL" || exit 1
echo "$DRIVER_SHA256  jdbc/$DRIVER" | sha256sum --check --quiet || exit 1

failures=0
for name in "${queries[@]}"; do
    # Queries that Ontop needs changed are here, the other ones are those of Squerall
    query=queries/$name.sparql
    [[ -f $query ]] || query=../input_files/queries/$name.sparql

    rm -f "results/$name.csv"
    docker run --rm -i --user "$(id -u):$(id -g)" --network "container:$container" \
        -v "$PWD:/ontop" -v "$PWD/jdbc/$DRIVER:/opt/ontop/lib/$DRIVER" \
        -v "$(realpath "$query"):/query.sparql" --entrypoint /opt/ontop/ontop $ONTOP \
        query -m /ontop/mapping.ttl -l /ontop/lenses.json -p /ontop/ontop.properties \
        -q /query.sparql -o "/ontop/results/$name.csv" < /dev/null > "results/$name.log" 2>&1

    # Ontop exits with 0 even if the query fails, but then it writes no results
    if [[ -s results/$name.csv ]]; then
        echo "$name: $(($(wc -l < "results/$name.csv") - 1)) rows"
    else
        echo "$name: FAILED, see results/$name.log" >&2
        failures=$((failures + 1))
    fi
done

[[ $failures -eq 0 ]]
