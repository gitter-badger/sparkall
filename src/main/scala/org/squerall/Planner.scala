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

  /** (left star, right star) -> predicate joining them */
  private val joinPredicates: Map[(String, String), String] =
    joins.map(join => (omitQuestionMark(join.left), omitQuestionMark(join.right)) -> join.predicate).toMap

  private val neededPredicates: Set[String] = {
    val occurrences = query.objects.values.groupBy(identity).mapValues(_.size)
    val aggregatedColumns = query.groupBy.toSeq.flatMap(_.aggregates).map(_.column).toSet

    query.objects.collect {
      case ((star, predicate), variable) if isSelected(variable) ||
        joins.exists(_.involves(variable)) ||
        occurrences(variable) > 1 || // Variables used with more than one predicate
        (predicate != RdfType && aggregatedColumns.contains(predicateColumn(star, predicate, prefixes))) => predicate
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
      transformationsOf(star, queryTransformations ++ sources.flatMap(mappedTransformations(star, _))),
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

  /** Functions of the mappings, for each join they have an effect on */
  private def mappedTransformations(star: String, source: DataSource): Seq[JoinTransformation] = {
    val name = omitQuestionMark(star)
    for {
      function <- source.functions
      ((left, right), joinPredicate) <- joinPredicates.toSeq
      // The left join operand is a predicate, the right one is an ID
      if function.predicate.fold(right == name)(predicate => left == name && joinPredicate == predicate)
    } yield JoinTransformation(left, right, onLeft = function.predicate.isDefined, Seq(Transformation.parse(function.transformation)))
  }

  private def transformationsOf(star: String, transformations: Seq[JoinTransformation]): Seq[ColumnTransformation] = {
    val name = omitQuestionMark(star)

    val onPredicate = transformations.filter(t => t.onLeft && t.left == name).lastOption.map(t => {
      val predicate = joinPredicates.getOrElse((t.left, t.right),
        throw new SquerallException(s"Cannot transform the join of ?${t.left} with ?${t.right}, the query has none"))
      ColumnTransformation(predicateColumn(star, predicate, prefixes), t.transformations)
    })
    val onId = transformations.filter(t => !t.onLeft && t.right == name).lastOption
      .map(t => ColumnTransformation(idColumn(star), t.transformations))

    onPredicate.toSeq ++ onId
  }
}
