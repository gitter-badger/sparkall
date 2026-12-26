# Squerall: one query plan for both engines

*Proposal, 26 December 2026. Nothing described here is built yet.*

> **Update:** Ontop has since run all 9 evaluation queries on Presto, returning the same values as Squerall in about the same time. It already supports most of what this proposal would add, so the recommendation is now to adopt it, unless Squerall's own engine is the research subject. See [the evaluation](../evaluation/ontop/README.md).

Squerall should translate each SPARQL query into one typed plan, and generate the SQL for both Spark and Presto from that plan. Today each engine assembles loose pieces of the query in its own way, so features such as `OPTIONAL`, `UNION` and `&&` would have to be built twice.

The work splits into nine pull requests. The first four replace the internals without changing any result. The other five add features and fix three known differences from standard SPARQL.

Four decisions are open, listed [at the end](#decisions-needed). The first one, whether to build this or adopt Ontop, should be settled before the work starts.

## The problem

Squerall can now reject the queries it does not support, but the current structure makes it hard to support them.

Today:

```mermaid
flowchart LR
  A[SPARQL] --> B["Loose pieces:<br/>stars, columns, filters as text"]
  B --> C[Spark: its own DataFrame code]
  B --> D[Presto: its own SQL code]
```

Proposed:

```mermaid
flowchart LR
  A[SPARQL] --> B["Typed query plan:<br/>scan, filter, join, union"]
  B --> C[One SQL writer]
  C --> D[Spark]
  C --> E[Presto]
```

- **There is no place for new features.** A query becomes a map of stars, a list of joins and a list of filters. None of these can hold an `OPTIONAL` or a `UNION`.
- **Filters are text.** A filter is a column name, an operator and a string, so it cannot hold `&&` or compare two variables.
- **Every feature is written twice.** Transformations, for example, exist once as Spark DataFrame code and once as Presto SQL.
- **Column names leak into the results.** Selecting `?l` returns a column called `p_label_ex`.

## Goals

- Add a SPARQL feature once, for both engines.
- Return what standard SPARQL returns, or fail with a clear error.
- Add a type of source without editing either engine.
- Keep the 9 evaluation queries working at every step.

Out of scope: a SPARQL endpoint, a query optimizer of our own, moving from Presto to Trino, and full SPARQL 1.1. Spark and Presto already push filters down and choose join strategies.

## The query plan

The plan is a tree of a few operators, whose columns are the variables of the query. Conditions are typed expressions instead of text.

```scala
sealed trait Plan
case class Scan(source: DataSource, columns: Seq[Column])       // one star, from one source
case class Filter(input: Plan, condition: Expr)
case class Join(left: Plan, right: Plan, on: Seq[(Expr, Expr)])
case class LeftJoin(left: Plan, right: Plan, on: Seq[(Expr, Expr)], condition: Option[Expr])
case class Union(inputs: Seq[Plan])
case class Aggregate(input: Plan, by: Seq[Variable], functions: Seq[AggregateColumn])
case class Project(input: Plan, variables: Seq[Variable])
case class Distinct(input: Plan)
case class Sort(input: Plan, keys: Seq[SortKey])
case class Limit(input: Plan, size: Long)

sealed trait Expr   // Variable, Constant, Comparison, And, Or, Not, IsBound, Like, Transformed
```

### From SPARQL to the plan

Jena already does the hard part. `Algebra.compile`, in the Jena 4.4 that Squerall uses, turns a query into a tree of operators that follows the SPARQL specification. Squerall translates that tree instead of reading the query text.

| SPARQL | Jena operator | Plan |
| --- | --- | --- |
| Triples | `bgp` | A `Scan` per star, with a `Join` between stars |
| Constant object, e.g. `"Bolt"` | `bgp` | `Filter` on the scanned column |
| `FILTER`, with `&&`, `\|\|` and `!` | `filter` | `Filter` |
| `OPTIONAL` | `leftjoin` | `LeftJoin`, holding the filters inside the `OPTIONAL` |
| `UNION` | `union` | `Union` |
| `GROUP BY`, aggregates | `group`, `extend` | `Aggregate` |
| `HAVING` | `filter` over `group` | `Filter` over `Aggregate` |
| `ORDER BY`, `LIMIT` | `order`, `slice` | `Sort`, `Limit` |

- **Several sources for a star** become a `Union` of scans, as today.
- **`TRANSFORM`** and the functions in the mappings become `Transformed` expressions on the join keys. They no longer need their own code in each engine.
- **Unknown operators are rejected**, so anything not translated still fails with a clear error. This replaces most of `SupportedFragment`.

## Matching standard SPARQL

Three known differences remain in the queries Squerall accepts. Each is fixed in the plan, so both engines get the fix.

| Difference | Example today | In the plan |
| --- | --- | --- |
| Missing values are returned as nulls | A product without a value still matches `?p ex:value ?v` | `Scan` drops rows where a required column is null. Only `OPTIONAL` produces nulls |
| Numbers in CSV files are sorted as text by Spark | `ORDER BY ?v` returns 10 before 5 | Columns take their type from `rr:datatype` in the mappings, otherwise from the source |
| Joins compare plain values, not IRIs | Product 10 can join a producer 10 | Columns know whether they hold an IRI or a plain value |

### IRIs need a gradual change

Strict IRIs would break every join of the evaluation queries. All five templates in [their mappings](../evaluation/input_files/mappings.ttl) are `http://example.com/{…}`, so product 10 and producer 10 have the same IRI. References to other entities are mapped as plain values, which never equal an IRI in SPARQL.

The proposal is to apply strict rules only where the mappings give enough information:

| Join between | Result |
| --- | --- |
| Two IRIs with the same template | Compares the keys only, so filters and joins still reach the source |
| Two IRIs with different templates | No rows, as in SPARQL, with a warning |
| An IRI and a plain value | Compares plain values as today, with a warning |

Mappings opt in by giving an object its own `rr:template`, e.g. `http://example.com/Producer/{producer}`. The evaluation mappings would move to one template per class. Q7, Q8 and Q10 would then need new filters, as they compare `?product` with a number.

### Limits of OPTIONAL

A variable that an `OPTIONAL` may leave unbound cannot be used to join another pattern. SPARQL has special rules for that case that SQL joins do not follow, so such queries stay rejected.

## Engines and sources

Both engines run SQL, so one SQL writer serves both, with a small dialect for each. Spark registers every source as a temporary view and runs the generated SQL. Its own optimizer handles SQL and DataFrames alike, so this should not cost performance.

| Dialect difference | Spark | Presto |
| --- | --- | --- |
| Quoting names | `` `name` `` | `"name"` |
| Text type | `STRING` | `VARCHAR` |
| Reading a source | Temporary view | Table of a catalog |

Each type of source becomes one class, which says how each engine reads it:

```scala
trait Connector {
  def sourceType: String                                       // e.g. "mongodb"
  def read(source: DataSource, spark: SparkSession): DataFrame // for Spark
  def prestoTable(source: DataSource): String                  // e.g. mongodb.bsbm.offers
}
```

The values now fixed in the code move to the config file, keeping today's values as defaults: `hdfs://localhost:9000`, the Presto catalog names, and MySQL as the only JDBC database.

Running and timing stay as they are: an untimed `prepare`, then one execution read to the last row.

## Order of work

Each step is one pull request that can be merged on its own. Work can stop after any step and leave a working system.

| # | Pull request | Results change? | Proof |
| --- | --- | --- | --- |
| 1 | Tests comparing Squerall with Jena on the same data | No | Differences found are listed as known |
| 2 | The plan, and its translation from SPARQL. Not used yet | No | Unit tests on plans |
| 3 | SQL writer and connectors. Spark switches to them | No | Same rows as before on all test and evaluation queries |
| 4 | Presto switches, and the old planner is deleted | No | Evaluation queries on live Presto |
| 5 | Constants, `&&`, `\|\|`, `!`, filters between variables, `HAVING` | New queries | Comparison with Jena |
| 6 | Missing values, column types and names of result columns | Yes, corrected | Comparison with Jena |
| 7 | IRIs from the templates in the mappings | Only where mappings opt in | Comparison with Jena |
| 8 | `OPTIONAL` | New queries | Comparison with Jena |
| 9 | `UNION` | New queries | Comparison with Jena |

### Comparing with Jena

The tests turn small CSV files into RDF by applying the mappings, then run the same query on Jena and on Squerall. Both must return the same rows, ignoring their order unless the query sorts. This checks correctness against an independent implementation instead of expected results written by hand.

CI runs this on Spark. Presto needs a server, so CI checks its generated SQL, and the evaluation queries run by hand on a live Presto from step 4 on.

## Alternatives

| Alternative | For | Against |
| --- | --- | --- |
| Adopt [Ontop](https://ontop-vkg.org/guide/) | Mature. Supports most of SPARQL 1.1, and lists Spark, Trino and PrestoDB as supported | Runs [all 9 evaluation queries](../evaluation/ontop/README.md) on Presto, but was not tried on Spark. `TRANSFORM` has to be rewritten, e.g. as a `FILTER` |
| Keep adding to the current code | No groundwork | `OPTIONAL` and `UNION` do not fit, and everything is written twice |
| Build on Apache Calcite | Provides a plan, an optimizer and SQL dialects | A large dependency for about ten operators |
| Keep only one engine | Half of the engine code | Loses the comparison between Spark and Presto |

## Risks

- **Spark SQL may differ from the DataFrame code** in details such as casts. Step 3 compares both on every query before the old code goes.
- **Execution times may change.** Rerun the evaluation on both engines after steps 3 and 4. Results from before and after should not be mixed.
- **Presto 304 is old** and may lack some SQL. Each new feature needs a check on it, and moving to Trino may become necessary.

## Decisions needed

- [ ] **Build this, or adopt Ontop?** Recommended: adopt Ontop, as it [ran the 9 evaluation queries](../evaluation/ontop/README.md) with the same results. Build this only if Squerall's own approach is the research subject, or if Spark is required and Ontop falls short on it.
- [ ] **Which names do result columns get?** Recommended: those of the query, so `?l` returns `l`. Scripts reading `p_label_ex` would need updating.
- [ ] **What happens when an IRI is joined with a plain value?** Recommended: keep today's comparison with a warning, as rejecting it would break existing mappings.
- [ ] **Do the evaluation mappings move to one IRI template per class?** Recommended: yes, in step 7, along with the filters of Q7, Q8 and Q10.
