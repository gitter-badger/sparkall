package org.squerall

/**
 * Answers a SPARQL query with the given executor.
 *
 * Originally created by mmami on 26.01.17
 */
class Run[A](executor: QueryExecutor[A]) extends Logging {

  def application(queryFile: String, mappingsFile: String, configFile: String): Unit = {
    val queryText = Files.read(queryFile)
    println(s"Going to execute the query: \n$queryText")

    logger.info("QUERY ANALYSIS")
    val (sparql, transformations) = JoinTransformation.extract(queryText)
    val query = new QueryAnalyser(sparql)
    val planner = new Planner(query)
    planner.checkStarsConnected()
    planner.checkTransformations(transformations)

    logger.info("MAPPING CONSULTATION")
    val mapper = new Mapper(mappingsFile, configFile)
    val starQueries = query.stars.toSeq.map { case (star, predicatesObjects) =>
      planner.starQuery(star, mapper.findDataSources(star, predicatesObjects), transformations)
    }

    logger.info("DATA COLLECTION")
    val dataByStar = starQueries.map(starQuery => starQuery.star -> executor.query(starQuery)).toMap
    val joined = if (dataByStar.size > 1) executor.join(planner.joins, dataByStar) else dataByStar.values.head

    val results = applyModifiers(joined, query, planner.selectedColumns)

    logger.info("QUERY EXECUTION")
    val start = System.nanoTime()
    executor.run(results)
    println(s"Time taken solely by the actual query execution: ${(System.nanoTime() - start) / 1000000}")
  }

  /** Applies GROUP BY, ORDER BY, SELECT and LIMIT */
  private def applyModifiers(data: A, query: QueryAnalyser, selectedColumns: Seq[String]): A = {
    val columns = selectedColumns ++ query.groupBy.toSeq.flatMap(_.aggregates).map(_.resultColumn)
    logger.info(s"Selected columns: $columns, ordered by: ${query.orderBy}")

    def sort(data: A): A = if (query.orderBy.isEmpty) data else executor.orderBy(data, query.orderBy)

    def project(data: A): A = executor.project(data, columns, query.isDistinct)

    val grouped = query.groupBy.fold(data)(executor.groupBy(data, _))

    // DISTINCT does not preserve order, so sort after it whenever the sorting columns are still there
    val sortLast = query.isDistinct && query.orderBy.forall(column => columns.contains(column.name))
    val projected = if (sortLast) sort(project(grouped)) else project(sort(grouped))

    query.limit.fold(projected)(executor.limit(projected, _))
  }
}
