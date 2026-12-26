package org.squerall

import org.apache.jena.graph.{Node, Triple}
import org.apache.jena.query.Query
import org.apache.jena.sparql.core.Var
import org.apache.jena.sparql.expr._
import org.apache.jena.sparql.syntax._
import org.apache.jena.vocabulary.RDF

import scala.collection.JavaConverters._

/**
 * The fragment of SPARQL that Squerall answers. Whatever is out of it is rejected, as ignoring a part of the query
 * would silently return wrong results.
 */
object SupportedFragment {

  private val Comparisons = Set("=", "!=", "<", "<=", ">", ">=")
  private val Aggregations = Set("sum", "min", "max", "avg", "count")
  private val RdfTypeNode: Node = RDF.Nodes.`type`

  /** Triples and filters of a query, once checked */
  case class Pattern(triples: Seq[Triple], filters: Seq[Filter])

  def unsupported(what: String): Nothing = throw new SquerallException(s"Query not supported: $what")

  def check(query: Query): Pattern = {
    checkClauses(query)

    val elements = query.getQueryPattern match {
      case group: ElementGroup => group.getElements.asScala
      case element => Seq(element)
    }
    val triples = elements.flatMap(triplesOf).distinct
    checkTriples(triples)

    val filters = elements.collect { case element: ElementFilter => filterOf(element.getExpr) }
    checkVariables(query, triples, filters)

    Pattern(triples, filters)
  }

  private def checkClauses(query: Query): Unit = {
    if (!query.isSelectType) unsupported("only SELECT queries are")
    if (query.hasDatasetDescription) unsupported("FROM")
    if (query.hasHaving) unsupported("HAVING")
    if (query.hasOffset) unsupported("OFFSET")
    if (query.hasValues) unsupported("VALUES")
    if (query.hasGroupBy && !query.getGroupBy.getExprs.isEmpty) unsupported("GROUP BY an expression, only variables")

    query.getProject.getExprs.asScala.foreach {
      case (_, _: ExprAggregator) =>
      case (name, expression) => unsupported(s"the expression $expression selected as $name")
    }
    if (query.hasAggregators && query.getGroupBy.isEmpty) unsupported("aggregation without GROUP BY")
    if (query.hasGroupBy && query.getAggregators.isEmpty) unsupported("GROUP BY without aggregation, use DISTINCT instead")
    query.getAggregators.asScala.map(_.getAggregator).foreach(aggregator => {
      // Printed as e.g. (sum ?price)
      val isSupported = aggregator.toPrefixString.stripPrefix("(").stripSuffix(")").split(" ") match {
        case Array(function, variable) => Aggregations(function) && variable.startsWith("?")
        case _ => false
      }
      if (!isSupported) unsupported(s"the aggregation $aggregator, only SUM, MIN, MAX, AVG and COUNT of a variable")
    })
  }

  private def triplesOf(element: Element): Seq[Triple] = element match {
    case block: ElementPathBlock => block.getPattern.asScala.toSeq.map(path =>
      if (path.isTriple) path.asTriple else unsupported(s"the property path $path"))
    case block: ElementTriplesBlock => block.getPattern.asScala.toSeq
    case _: ElementFilter => Nil
    case _: ElementOptional => unsupported("OPTIONAL")
    case _: ElementUnion => unsupported("UNION")
    case _: ElementMinus => unsupported("MINUS")
    case _: ElementBind => unsupported("BIND")
    case _: ElementData => unsupported("VALUES")
    case _: ElementSubQuery => unsupported("sub-queries")
    case _: ElementNamedGraph => unsupported("GRAPH")
    case _: ElementService => unsupported("SERVICE")
    case other => unsupported(s"the nested pattern $other")
  }

  private def checkTriples(triples: Seq[Triple]): Unit = {
    if (triples.isEmpty) unsupported("a query without triple patterns")

    triples.foreach(triple => {
      val (subject, predicate, obj) = (triple.getSubject, triple.getPredicate, triple.getObject)

      if (Seq(subject, obj).exists(Var.isBlankNodeVar)) unsupported(s"blank nodes, use variables instead")
      if (!subject.isVariable) unsupported(s"the constant subject $subject")
      if (!predicate.isURI) unsupported(s"the variable predicate $predicate")
      if (predicate == RdfTypeNode) {
        if (!obj.isURI) unsupported(s"rdf:type followed by $obj, only by a class")
      } else if (!obj.isVariable)
        unsupported(s"the constant object $obj, use a variable and FILTER instead")
      if (subject == obj) unsupported(s"$subject being both the subject and the object of a triple")
    })

    val attributes = triples.filter(_.getPredicate != RdfTypeNode)
    attributes.groupBy(triple => (triple.getSubject, triple.getPredicate)).foreach { case ((subject, predicate), same) =>
      if (same.size > 1) unsupported(s"several objects for the predicate $predicate of $subject")
    }

    val subjects = triples.map(_.getSubject).toSet
    attributes.groupBy(_.getObject).foreach { case (obj, same) =>
      if (same.size > 1 && !subjects(obj)) unsupported(
        s"joining objects. $obj is the object of several triples, so it also has to be the subject of one")
    }
  }

  private def checkVariables(query: Query, triples: Seq[Triple], filters: Seq[Filter]): Unit = {
    val objects = triples.map(_.getObject).filter(_.isVariable).map(_.toString).toSet
    val subjects = triples.map(_.getSubject.toString).toSet
    val all = objects ++ subjects

    filters.map(_.variable).foreach(variable =>
      if (!objects(variable)) unsupported(s"FILTER on $variable, which is not the object of any triple"))

    if (query.hasGroupBy) query.getGroupBy.getVars.asScala.map(_.toString).foreach(variable =>
      if (subjects(variable)) unsupported(s"GROUP BY $variable, which is the subject of a triple"))

    // Other expressions are rejected when looking for their column
    val sorted = Option(query.getOrderBy).toSeq.flatMap(_.asScala).map(_.expression).filter(_.isVariable).map(_.asVar)
    sorted.filter(variable => all(variable.toString)).foreach(variable => {
      if (query.isDistinct && !query.getProjectVars.contains(variable))
        unsupported(s"SELECT DISTINCT sorted by $variable, which is not selected")
      if (query.hasGroupBy && !query.getGroupBy.getVars.contains(variable))
        unsupported(s"ORDER BY $variable, which is not in GROUP BY")
    })

    val aliases = query.getProject.getExprs.keySet.asScala
    query.getProjectVars.asScala.filterNot(aliases).map(_.toString).foreach(variable =>
      if (!all(variable)) unsupported(s"selecting $variable, which is not in any triple"))
  }

  private def filterOf(expression: Expr): Filter = expression match {
    case comparison: ExprFunction2 if Comparisons(comparison.getOpName) &&
      comparison.getArg1.isVariable && comparison.getArg2.isConstant =>
      Filter(comparison.getArg1.asVar.toString, comparison.getOpName, constantOf(comparison.getArg2.getConstant))
    case regex: E_Regex => regex.getArgs.asScala.filter(_ != null) match {
      case Seq(variable, pattern) if variable.isVariable && pattern.isConstant && pattern.getConstant.isString =>
        checkLikePattern(pattern.getConstant.getString)
        Filter(variable.asVar.toString, "regex", constantOf(pattern.getConstant))
      case _ => unsupported(s"FILTER $expression, regex only takes a variable and a pattern")
    }
    case _ => unsupported(s"FILTER $expression. It has to compare a variable with a constant, in this order. " +
      "Write conditions linked by && as several filters")
  }

  /** Patterns are those of SQL LIKE, so real regular expressions would match something else */
  private def checkLikePattern(pattern: String): Unit =
    if (!pattern.exists("%_".contains(_)) || pattern.exists("^$*+?[]|\\".contains(_)))
      unsupported(s"""the regular expression "$pattern". Use % for any characters and _ for a single one, e.g. "%text%"""")

  private def constantOf(value: NodeValue): String = {
    lazy val text = value.asNode.getLiteralLexicalForm
    if (value.isNumber || value.isBoolean) text
    else if (value.isString && !text.exists("\"\\".contains(_))) "\"" + text + "\""
    else unsupported(s"$value in a FILTER, only numbers, booleans and strings without \\ and double quotes")
  }
}
