package org.squerall

import org.squerall.Naming._

/**
 * Works out how stars are joined, and which columns are needed from each.
 *
 * Originally created by mmami on 06.07.17
 */
class Planner(query: QueryAnalyser) extends Logging {

  import query.prefixes

  /** Two stars are joined when the subject of one is an object of the other */
  val joins: Seq[Join] =
    for ((star, pairs) <- query.stars.toSeq; (predicate, obj) <- pairs if query.stars.contains(obj))
      yield Join(star, obj, predicate, predicateColumn(star, predicate, prefixes))

  private val neededPredicates: Set[String] = {
    val occurrences = query.objects.values.groupBy(identity).mapValues(_.size)
    // GROUP BY and ORDER BY may use variables that are not SELECTed
    val modifierColumns = (query.groupBy.toSeq.flatMap(groupBy => groupBy.columns ++ groupBy.aggregates.map(_.column)) ++
      query.orderBy.map(_.name)).toSet

    query.objects.collect {
      case ((star, predicate), variable) if isSelected(variable) ||
        joins.exists(_.involves(variable)) ||
        occurrences(variable) > 1 || // Variables used with more than one predicate
        (predicate != RdfType && modifierColumns.contains(predicateColumn(star, predicate, prefixes))) => predicate
    }.toSet
  }

  /** Columns to project out, in the order of SELECT and aggregations aside */
  val selectedColumns: Seq[String] = query.projectedVariables.flatMap(name => {
    val asObject = query.objects.toSeq.collect {
      case ((star, predicate), variable) if omitQuestionMark(variable) == name => predicateColumn(star, predicate, prefixes)
    }
    val asSubject = query.stars.keys.map(omitQuestionMark).filter(_ == name)
    asObject ++ asSubject
  })

  logger.info(s"Joins: $joins")
  logger.info(s"Needed predicates: $neededPredicates")

  private def isSelected(variable: String): Boolean =
    query.projectedVariables.contains(omitQuestionMark(variable))

  /** Joins can only be computed if every star is reachable from the others. Fail early otherwise */
  def checkStarsConnected(): Unit = {
    @scala.annotation.tailrec
    def reach(reached: Set[String]): Set[String] = {
      val next = reached ++ joins.filter(join => reached(join.left) || reached(join.right)).flatMap(j => Seq(j.left, j.right))
      if (next.size == reached.size) reached else reach(next)
    }

    val stars = query.stars.keySet.toSet
    val reached = reach(stars.take(1))
    val unreached = stars -- reached
    if (unreached.nonEmpty)
      throw new SquerallException(
        s"Query not supported: no join connects ${unreached.mkString(", ")} to ${reached.mkString(", ")}")
  }

  /** @param queryTransformations transformations declared in the query. Those of the mappings take precedence */
  def starQuery(star: String, sources: Seq[DataSource], queryTransformations: Seq[JoinTransformation]): StarQuery = {
    if (sources.isEmpty) throw new SquerallException(s"No relevant source detected for $star")

    StarQuery(
      star,
      sources.map(source => SourceQuery(source, columnsOf(star, source))),
      transformationsOf(star, sources, queryTransformations),
      filtersOf(star))
  }

  private def columnsOf(star: String, source: DataSource): Seq[SelectColumn] = {
    val filtered = query.filters.map(_.variable).toSet

    val subject = if (isSelected(star)) Some(SelectColumn(source.idAttribute, omitQuestionMark(star))) else None
    val objects = source.attributes.collect {
      case (predicate, attribute) if neededPredicates(predicate) || filtered(query.objects((star, predicate))) =>
        SelectColumn(s"`$attribute`", predicateColumn(star, predicate, prefixes))
    }
    val id = if (joins.exists(_.involves(star))) Some(SelectColumn(source.idAttribute, idColumn(star))) else None

    subject.toSeq ++ objects ++ id
  }

  private def filtersOf(star: String): Seq[ColumnFilter] =
    for {
      filter <- query.filters
      // Only one predicate is expected to have a given variable in the same star
      predicate <- query.objects.collectFirst { case ((`star`, predicate), filter.variable) => predicate }
    } yield ColumnFilter(predicateColumn(star, predicate, prefixes), filter.operator, filter.value)

  private def transformationsOf(star: String,
                                sources: Seq[DataSource],
                                queryTransformations: Seq[JoinTransformation]): Seq[ColumnTransformation] = {
    val declared = queryTransformations.collect {
      case t if t.onLeft && s"?${t.left}" == star => ColumnTransformation(joinOf(t).leftColumn, t.transformations)
      case t if !t.onLeft && s"?${t.right}" == star => ColumnTransformation(idColumn(star), t.transformations)
    }

    // Only functions having an effect on a join
    val mapped = sources.flatMap(_.functions).flatMap(function => {
      val columns = function.predicate match {
        case Some(predicate) => joins.filter(join => join.left == star && join.predicate == predicate).map(_.leftColumn)
        case None => joins.filter(_.right == star).map(_.rightColumn)
      }
      columns.distinct.map(ColumnTransformation(_, Seq(Transformation.parse(function.transformation))))
    })

    val all = declared ++ mapped
    all.map(_.column).distinct.map(column => all.filter(_.column == column).last)
  }

  /** Ignoring a transformation would change the results, so make sure that each one has an effect */
  def checkTransformations(transformations: Seq[JoinTransformation]): Unit = {
    transformations.foreach(joinOf)
    transformations.groupBy(t => if (t.onLeft) joinOf(t).leftColumn else joinOf(t).rightColumn).values.foreach(same =>
      if (same.size > 1)
        throw new SquerallException(s"Several transformations of the same values: ${same.mkString(", ")}. Chain them instead"))
  }

  private def joinOf(t: JoinTransformation): Join =
    joins.filter(join => join.left == s"?${t.left}" && join.right == s"?${t.right}") match {
      case Seq(join) => join
      case Seq() => throw new SquerallException(s"Cannot transform the join of ?${t.left} with ?${t.right}, the query has none")
      case several if !t.onLeft => several.head // They all use the same ID
      case _ => throw new SquerallException(
        s"Cannot transform the join of ?${t.left} with ?${t.right}, as several predicates join them")
    }
}
