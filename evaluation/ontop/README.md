# The evaluation queries on Ontop

[Ontop](https://ontop-vkg.org/guide/) translates SPARQL to SQL, like Squerall does for Presto. This folder runs the 9 evaluation queries on it, to decide whether Squerall needs the [query plan redesign](../../docs/query-plan-design.md).

**Ontop 5.5.0 returned the same values as Squerall for all 9 queries, in about the same time.** This was measured on 26 December 2026, on the Presto 304 server of the evaluation Docker image.

## Running it

1. Build and start the Docker image of Squerall, from the root of the repository:
   ```
   docker build -t squerall .
   docker run -it --name squerall squerall
   ```
2. In that container, load the data and leave the container running:
   ```
   bash ~/load-data.sh
   ```
3. In another terminal, run all the queries, or only some:
   ```
   evaluation/ontop/run-ontop.sh squerall
   evaluation/ontop/run-ontop.sh squerall Q1 Q7
   ```

Results are written to `results/`. The script downloads the Ontop image and the Presto driver the first time.

## Results

| Query | Rows | Ontop (ms) | Squerall (ms) |
| --- | ---: | ---: | ---: |
| Q1 | 10 | 90.5 | 78 |
| Q2 | 20000 | 83 | 86 |
| Q3 | 0 | 56 | 49 |
| Q4 | 10 | 119.5 | 116.5 |
| Q5 | 5 | 82 | 75 |
| Q6 | 0 | 68 | 60.5 |
| Q7 | 15 | 85.5 | 78.5 |
| Q8 | 5 | 140.5 | 164.5 |
| Q10 | 10 | 109.5 | 93 |
| Sum | | 834.5 | 801 |

- **Times** are how long Presto took to execute the SQL of each system: medians of 4 runs, alternating between both. The differences are within the variation between runs, and the data is small.
- **A whole run**, starting a JVM for each query, took 2.8 s per query on Ontop and 1.9 s on Squerall. Ontop first looks up the tables at every run.
- **Values** were compared with those of Squerall on Spark, reducing IRIs to their IDs and dates to days. Squerall also returns extra copies of joined variables in Q7 and Q8, which were left out.

Ontop also ran queries that Squerall rejects: `OPTIONAL`, `UNION`, `&&`, `||`, constants, `HAVING`, and a join on `id + 1` written as a `FILTER`. Their results matched SQL written by hand. It leaves out rows with missing values, as SPARQL requires.

## What differs from the Squerall setup

- **Mappings** are in R2RML, with one IRI template per class, e.g. `http://example.com/Product/{nr}`. References to other entities are IRIs too.
- **[lenses.json](lenses.json)** declares the key of each table, as Presto does not provide it. Ontop uses keys to avoid joining a table with itself.
- **Four queries** are changed, in [queries](queries):
  - Q7 and Q8 compare `?product` with an IRI instead of the number 9.
  - Q10 compares the identifier of the product with 9, as an IRI has no order.
  - Q6 looks for `prelate` instead of `%prelate%`, as `regex` takes real regular expressions.

## Limits

- Ontop on Spark was not tried. It needs the SQL server of Spark.
- Ontop does not read MongoDB, Cassandra or files itself, so it depends on Presto or a similar engine.
- Of the transformations of Squerall, only adding a number to a join key was tried.
