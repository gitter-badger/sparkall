# Squerall
An implementation of the so-called Semantic Data Lake, using Apache Spark and Presto. Semantic Data Lake is a Data Lake accessed using Semantic Web technologies: ontologies and query language (SPARQL).

Currently supported data sources:
- CSV
- Parquet
- MongoDB
- Cassandra
- JDBC (MySQL)

To get an understanding of Squerall basics, which also helps understand the installation steps hereafter, we need to understand the concepts below:

### 1. Mapping Language and Data Lake Schema
A virtual schema is added to the Data Lake by _mapping_ data elements, e.g., tables and attributes to ontology concepts, e.g., classes and predicates. We benefit from [RML](http://rml.io/) mappings to express those schema mapping links.

An example of such mappings is given below. It maps a collection named _Offer_ (`rml:source "//Offer"`) in a MongoDB database to an ontology class _Offer_ (`rr:class schema:Offer`), meaning that every document in the collection is of type `schema:Offer`. The mappings also link the collection fields `validTo`, `publisher` and `producer` to ontology predicates `bsbm:validTo`, `dc:publisher` and `bsbm:producer`, respectively. The `_id` field found in `rr:subjectMap rr:template "http://example.com/{_id}"` triple points to the primary key of the MongoDB collection.

```turtle
<#OfferMapping>
	rml:logicalSource [
		rml:source "//Offer";
		nosql:store nosql:mongodb
	];
	rr:subjectMap [
		rr:template "http://example.com/{_id}";
		rr:class schema:Offer
	];

	rr:predicateObjectMap [
		rr:predicate bsbm:validTo;
		rr:objectMap [rml:reference "validTo"]
	];

	rr:predicateObjectMap [
		rr:predicate dc:publisher;
		rr:objectMap [rml:reference "publisher"]
	];

	rr:predicateObjectMap [
		rr:predicate bsbm:producer;
		rr:objectMap [rml:reference "producer"]
	] .
```

Note the presence of the triple `nosql:store nosql:mongodb`, it contains an addition to RML mappings from the [NoSQL ontology](http://purl.org/db/nosql#) to allow stating what type of source it is being mapped.

See [mappings.ttl](evaluation/input_files/mappings.ttl) for a complete mappings file.

### 2. Data Connection Configurations
In order for data to connect to a data source, users need to provide a set of config parameters, in JSON format. This differs from data source to another, for example for a MongoDB collection, the config parameters could be: database host URL, database name, collection name, and replica set name.

```JSON
{
  "type": "mongodb",
  "options": {
    "url": "127.0.0.1",
    "database": "bsbm",
    "collection": "offer",
    "options": "replicaSet=mongo-rs"
  },
  "source": "//Offer",
  "entity": "Offer"
}
```

It is necessary to link the configured source (`"source": "//Offer"`)  to the mapped source (`rml:logicalSource rml:source "//Offer"`, see Mapping section above)

These objects are listed under `sources`, see [config](evaluation/input_files/config) for a complete config file.

### 3. SPARQL Query Interface
SPARQL queries are expressed using the Ontology terms the data was previously mapped to. SPARQL query should conform to the currently supported SPARQL fragment:

```
Query       := Prefix* SELECT Distinguish WHERE { Clauses } Modifiers?
Prefix      := PREFIX "string:" IRI
Distinguish := DISTINCT? ("*" | (Var | Aggregate)+)
Aggregate   := (AggOpe(Var) AS Var)
AggOpe      := SUM | MIN | MAX | AVG | COUNT
Clauses     := TP* Filter*
Filter      := FILTER (Var FiltOpe Literal)
             | FILTER regex(Var, "%string%")
FiltOpe     := = | != | < | <= | > | >=
TP          := Var IRI Var . | Var rdf:type IRI .
Var         := "?string"
Modifiers   := (GROUP BY Var+)? (ORDER BY (ASC|DESC)? Var ...)? (LIMIT k)?
```

In `regex`, `%` matches any sequence of characters and `_` any single one, as in SQL `LIKE`. The namespace of every predicate has to be declared with a `PREFIX`, as it names the result columns: `?offer bsbm:price ?p` becomes `offer_price_bsbm`.

Anything else is rejected with an error saying what is not supported, before any data is read. In particular:
* `OPTIONAL`, `UNION`, `MINUS`, `BIND`, `VALUES`, `HAVING`, `OFFSET`, property paths and sub-queries.
* Constants as subject or object. Instead of `?p rdfs:label "Bolt"`, write `?p rdfs:label ?l . FILTER (?l = "Bolt")`.
* Conditions linked by `&&` or `||`. Instead of `&&`, write several filters.
* Filters between variables (e.g., `FILTER (?a = ?b)`), and on a variable that is only a _subject_.
* Object-to-object joins, and a predicate used twice with the same subject.
* Grouping by, or aggregating, a _subject_ variable.
* Sorting by a variable that is missing from `SELECT DISTINCT`, or from `GROUP BY` if there is one.
* Mappings whose `rr:template` ends with several attributes, e.g. `http://example.com/{country}-{nr}`.
* `TRANSFORM` on a join that the query does not have.

Some results still differ from standard SPARQL:
* Joins and filters compare the plain values of the sources, not IRIs. A filter on a join variable takes its ID: `FILTER (?product = 9)`.
* Rows with missing values are returned with nulls.

Also:
* When using a SPARQL query with only one star, add the object variable to SELECT.


### 4. Data Transformations for joins
Data from different data sources may not be readily joinable. Squerall allows the users to declare transformations that are executed on the fly on query-time on join keys. Transformations that hold for all queries can be declared at the mapping level, and those that change from one query to another at the query level.

#### 4.1 Mappings level
Combining FNO along RML mappings allows users to declare that certain data values are not directly mapped to an ontology term, but first transformed using FNO function. For example take the last `rr:predicateObjectMap` and change it as follows:
```turtle
	rr:predicateObjectMap [
		rr:predicate bsbm:producer;
		rr:objectMap <#FunctionMap>
	] .
```
Next:
```turtle
<#FunctionMap>
 fnml:functionValue [
   rml:logicalSource "//Offer" ;

   rr:predicateObjectMap [
     rr:predicate fno:executes ;
     rr:objectMap [rr:constant grel:scale] ] ;

   rr:predicateObjectMap [
     rr:predicate grel:valueParam1 ;
     rr:objectMap [rr:reference "producer"]
   ] ;
   
   rr:predicateObjectMap [
     rr:predicate grel:valueParam2 ;
     rr:objectMap [rr:reference "+123"]
   ] ;

] .
```

This adds 123 to all the values of the attribute `producer`. The first parameter is the attribute, the next ones are the parameters of the function. `rml:logicalSource` has to be the source of the mapping using the function. Available functions are `grel:scale`, `grel:toInt`, `grel:skip`, `grel:substitute`, `grel:replace`, `grel:prefix` and `grel:postfix`, corresponding to the transformations listed below.

#### 4.2 Query level (experimental)
Users add a clause at the very end of the basic graph pattern (BGP), in this way:
`TRANSFORM(?leftVariable?rightVariable.[l|r].[transformation]+)`, separating several ones with `&&`. For example, `TRANSFORM(?author?book.l.scl(+123))` instructs Squerall to add 123 to all join values of the left star (e.g., author.hasBook). With `.r` instead, i.e. `TRANSFORM(?author?book.r.scl(+123))`, the transformation(s) apply to the ID of the right star. The list of available transformations is as follows:
- `scl(+int)`, `scl(-int)`, `scl(*int)` shift or scale the join values up or down with a certain numerical value. The operator is mandatory.
- `toInt` cast the join values to integers.
- `skp(val)` skip a value, so no join using it is possible.
- `substit(val1,val2)` substitute the value `val1` with `val2` whenever encountered in the join values.
- `replc(val1,val2)` replace a substring in the join value with another substring.
- `prefix(val)` add a prefix to every join value.
- `postfix(val)` add a postfix to every join value.

## Setup and Execution

Prerequisites:
- JDK 11
- [Maven](https://maven.apache.org/install.html). It downloads the Scala 2.12 compiler by itself

To build Squerall from the source, run:
```
git clone https://github.com/logicalfarhad/Squerall.git
cd Squerall
mvn package
```
This also runs the tests, `mvn test` runs only them. You find *squerall-1.0.0.jar* in the `target` folder. It does not include Spark, which `spark-submit` provides.

### Running
Squerall takes the following arguments, in this order:

| Argument | Description |
|---|---|
| query file | A file containing a SPARQL query, only |
| mappings file | RML mappings linking data to ontology terms (classes and properties), in Turtle format |
| config file | How to access the data sources (e.g. host, user, password), in JSON format |
| master URI | Spark master, or Presto JDBC URL |
| `r` or `n` | Whether to reorder joins. Currently ignored |
| `s` or `p` | Query engine: Spark or Presto |
| output directory | Optional, Spark only: where to write all the results, in JSON format. It is replaced at every run, so it must be new, empty or hold only previous results. Without it, all the results are fetched into the memory of the driver, which Spark limits to 1 GB by default (`spark.driver.maxResultSize`). In both cases, the first 50 are printed |

#### Spark
Squerall uses Spark 3.5.10, and the cluster must run Spark 3.5 too. Download it from the [Spark website](https://spark.apache.org/downloads.html). Spark runs either in a single node or in a cluster, see the [standalone cluster guide](https://spark.apache.org/docs/3.5.10/spark-standalone.html).

```
/bin/spark-submit --class org.squerall.Main --master [master URI] --executor-memory [memory] squerall-1.0.0.jar [query file] [mappings file] [config file] [master URI] n s [output directory]
```

For example:
```
/bin/spark-submit --class org.squerall.Main --master spark://172.14.160.146:3077 --executor-memory 250G squerall-1.0.0.jar query.sparql mappings.ttl config spark://172.14.160.146:3077 n s /path/to/results
```

#### Presto
```
java -cp squerall-1.0.0.jar org.squerall.Main query.sparql mappings.ttl config jdbc:presto://localhost:8080 n p
```
Presto needs a catalog for each type of source: `hive` (CSV and Parquet), `cassandra`, `mongodb` and `mysql`. See [examples](evaluation/Presto_files/catalog).

#### Execution time
Squerall executes a query once and prints its `Query execution time`, in milliseconds. For both engines, it goes from accessing the sources to the last result. It leaves out analysing the query and the mappings, starting Spark, opening the connection to Presto, and printing the results. If the query fails, no time is printed and the exit code is not 0.

To compare Spark with Presto:
* Run Spark without an output directory, otherwise the time includes writing the results.
* Spark starts cold at every run, whereas the Presto server is already running and warms up from one query to the next.
* Run each query several times, as a single time varies.

#### Hadoop
CSV and Parquet sources without a scheme (e.g. `/root/data/person.csv`) are read by Spark from HDFS at `hdfs://localhost:9000`. Use a full URI in both the mappings and config files to read from elsewhere, e.g. `file:///root/data/person.csv` or `hdfs://namenode:9000/person.csv`.

HDFS is only needed for the former. Download Hadoop from the [Hadoop website](https://hadoop.apache.org/releases.html).

## Evaluation
See [evaluation](evaluation/README.md) for queries, mappings and results over data generated with the Berlin Benchmark (BSBM).

Credits
-------

Squerall was originally created by Mohamed Nadjib Mami.

License
-------

This project is openly shared under the terms of the __Apache License
v2.0__ ([read for more](./LICENSE)).
