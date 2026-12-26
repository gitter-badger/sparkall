package org.squerall

import org.apache.jena.graph.{Node, Triple}
import org.apache.jena.query.{Query, QueryFactory}
import org.apache.jena.shared.PrefixMapping
import org.apache.jena.sparql.syntax._
import org.apache.jena.sparql.util.FmtUtils
import org.apache.jena.vocabulary.RDF
import org.squerall.Naming._

import scala.collection.JavaConverters._
import scala.collection.mutable

/** Extracts from a SPARQL query the parts that the execution needs. Variables keep their question mark */
class QueryAnalyser(queryText: String) extends Logging {

  private val NoPrefixes = PrefixMapping.Factory.create()

  private val query: Query = QueryFactory.create(queryText)

  /** Namespace -> prefix */
  val prefixes: Map[String, String] =
    query.getPrologue.getPrefixMapping.getNsPrefixMap.asScala.map(_.swap).toMap

  /** Names of the SELECTed variables, without question mark */
  val projectedVariables: Seq[String] = query.getResultVars.asScala

  val isDistinct: Boolean = query.isDistinct

  val limit: Option[Int] = if (query.hasLimit) Some(query.getLimit.toInt).filter(_ > 0) else None

  private val triples: Seq[(String, String, String)] =
    topLevelTriples.map(t => (show(t.getSubject), showPredicate(t.getPredicate), show(t.getObject)))

  /** Star-shaped graph patterns: subject -> (predicate, object) pairs */
  val stars: collection.Map[String, collection.Set[(String, String)]] = {
    val bySubject = new mutable.HashMap[String, mutable.Set[(String, String)]] with mutable.MultiMap[String, (String, String)]
    triples.foreach { case (s, p, o) => bySubject.addBinding(s, (p, o)) }
    bySubject
  }

  /** (star, predicate) -> object. TODO: assuming no (star, predicate) with two variables */
  val objects: collection.Map[(String, String), String] =
    mutable.HashMap(triples.map { case (s, p, o) => (s, p) -> o }: _*)

  val filters: Seq[Filter] = {
    val found = Seq.newBuilder[Filter]
    ElementWalker.walk(query.getQueryPattern, new ElementVisitorBase {
      override def visit(element: ElementFilter): Unit =
        // Printed as e.g. (> ?price 10). 3 not to split a string value having white spaces
        element.getExpr.toString.replace("(", "").replace(")", "").split(" ", 3) match {
          case Array(operator, variable, value) => found += Filter(variable, operator, value)
          case _ => throw new SquerallException(s"Filter not supported: ${element.getExpr}")
        }
    })
    found.result()
  }

  /** Object variable -> its column */
  private val columnsByVariable: Map[String, () => String] =
    (for ((star, pairs) <- stars.toSeq; (predicate, variable) <- pairs)
      yield variable -> (() => predicateColumn(star, predicate, prefixes))).toMap

  private def columnOf(variable: String): String = columnsByVariable.getOrElse(variable,
    throw new SquerallException(s"$variable cannot be sorted, grouped or aggregated, as it is not the object of any triple"))()

  val orderBy: Seq[SortColumn] =
    Option(query.getOrderBy).toSeq.flatMap(_.asScala).map(condition =>
      SortColumn(columnOf(condition.expression.toString), ascending = condition.direction != Query.ORDER_DESCENDING))

  val groupBy: Option[GroupBy] =
    if (query.hasGroupBy) {
      val columns = query.getGroupBy.getVars.asScala.map(variable => columnOf(variable.toString))
      val aggregates = query.getAggregators.asScala.map(_.getAggregator.toPrefixString).map(printed =>
        // Printed as e.g. (sum ?price)
        printed.stripPrefix("(").stripSuffix(")").split(" ") match {
          case Array(function, variable) => Aggregate(columnOf(variable), function)
          case _ => throw new SquerallException(s"Aggregation not supported: $printed")
        })
      Some(GroupBy(columns, aggregates.distinct))
    } else None

  logger.info(s"Prefixes: $prefixes")
  logger.info(s"Projected variables: ${projectedVariables.mkString(", ")}")
  logger.info(s"Stars: $stars")
  logger.info(s"Filters: $filters")

  // TODO: Support OPTIONAL
  private def topLevelTriples: Seq[Triple] = {
    val elements = query.getQueryPattern match {
      case group: ElementGroup => group.getElements.asScala
      case element => Seq(element)
    }
    elements.flatMap {
      case block: ElementPathBlock => block.getPattern.asScala.map(path =>
        if (path.isTriple) path.asTriple else throw new SquerallException(s"Property paths are not supported: $path"))
      case block: ElementTriplesBlock => block.getPattern.asScala
      case _: ElementFilter => Nil
      case other =>
        logger.warn(s"Ignoring a clause that is not supported: $other")
        Nil
    }
  }

  /** Without prefixes, otherwise Jena abbreviates IRIs of well-known vocabularies, e.g. rdfs:label */
  private def show(node: Node): String = FmtUtils.stringForNode(node, NoPrefixes)

  private def showPredicate(node: Node): String = if (node == RDF.Nodes.`type`) RdfType else show(node)
}
