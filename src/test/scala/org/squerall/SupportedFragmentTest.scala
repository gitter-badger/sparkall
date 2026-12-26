package org.squerall

import org.junit.Assert._
import org.junit.Test

import java.io.File

class SupportedFragmentTest {

  private def plan(query: String): Planner = {
    val (sparql, transformations) = JoinTransformation.extract("PREFIX ex: <http://ex.org/v/> " + query)
    val planner = new Planner(new QueryAnalyser(sparql))
    planner.checkStarsConnected()
    planner.checkTransformations(transformations)
    planner
  }

  private def assertRejected(query: String, reason: String): Unit =
    try {
      plan(query)
      fail(s"Should have been rejected: $query")
    } catch {
      case e: SquerallException => assertTrue(s"Expected '$reason' in: ${e.getMessage}", e.getMessage.contains(reason))
    }

  private def assertPatternRejected(pattern: String, reason: String): Unit =
    assertRejected(s"SELECT ?l WHERE { ?p ex:label ?l . $pattern }", reason)

  private val Join = "?p ex:label ?l . ?p ex:producer ?m . ?m ex:name ?n ."

  @Test def acceptsTheEvaluationQueries(): Unit = {
    val queries = new File("evaluation/input_files/queries").listFiles
    assertEquals(9, queries.length)
    queries.foreach(file => new Planner(new QueryAnalyser(Files.read(file.getPath))).checkStarsConnected())
  }

  @Test def rejectsConstants(): Unit = {
    assertPatternRejected("?p ex:country \"DE\"", "constant object")
    assertPatternRejected("?p ex:producer ex:Acme", "constant object")
    assertPatternRejected("ex:Bolt ex:value ?v", "constant subject")
  }

  @Test def rejectsOtherTriples(): Unit = {
    assertPatternRejected("?p ?any ?v", "variable predicate")
    assertPatternRejected("?p a ?class", "rdf:type")
    assertPatternRejected("?p ex:producer [ ex:name ?n ]", "blank nodes")
    assertPatternRejected("?p ex:producer/ex:name ?n", "property path")
    assertPatternRejected("?p ex:similar ?p", "both the subject and the object")
    assertPatternRejected("?p ex:label ?other", "several objects")
    assertPatternRejected("?p ex:altLabel ?l", "joining objects")
    assertPatternRejected("?p ex:producer ?m . ?m ex:name ?l", "joining objects")
  }

  @Test def rejectsOtherPatterns(): Unit = {
    assertPatternRejected("OPTIONAL { ?p ex:value ?v }", "OPTIONAL")
    assertPatternRejected("{ ?p ex:value ?v } UNION { ?p ex:price ?v }", "UNION")
    assertPatternRejected("MINUS { ?p ex:value ?v }", "MINUS")
    assertPatternRejected("BIND(1 AS ?v)", "BIND")
    assertPatternRejected("VALUES ?l { \"Bolt\" }", "VALUES")
    assertPatternRejected("{ SELECT ?p WHERE { ?p ex:value ?v } }", "sub-queries")
    assertPatternRejected("GRAPH ex:g { ?p ex:value ?v }", "GRAPH")
    assertPatternRejected("?x ex:rating ?r", "no join connects")
  }

  @Test def rejectsFilters(): Unit = {
    val value = "?p ex:value ?v ."
    Seq("?v > 4 && ?v < 6", "?v = 1 || ?v = 2", "!(?v = 1)", "4 < ?v", "?v = ?l", "?v + 1 > 4", "bound(?v)", "?v IN (1, 2)",
      "EXISTS { ?p ex:price ?x }", "str(?v) = \"1\"").foreach(filter =>
      assertPatternRejected(s"$value FILTER($filter)", "FILTER"))
    Seq("ex:Acme", "\"2008-01-01\"^^<http://www.w3.org/2001/XMLSchema#date>", "\"a\"@en", "'a\"b'", "'a\\\\'").foreach(constant =>
      assertPatternRejected(s"$value FILTER(?v = $constant)", "in a FILTER"))
    assertPatternRejected("FILTER(?p = 1)", "FILTER on ?p")
    assertPatternRejected("FILTER(?absent = 1)", "FILTER on ?absent")
  }

  @Test def rejectsRegularExpressions(): Unit = {
    Seq("Bo", "^Bo%", "Bo.*%", "[ab]%").foreach(pattern =>
      assertPatternRejected("FILTER regex(?l, \"" + pattern + "\")", "regular expression"))
    assertPatternRejected("FILTER regex(?l, \"%(bo%\")", "Invalid query")
    assertPatternRejected("FILTER regex(?l, \"%bo%\", \"i\")", "regex only takes")
  }

  @Test def rejectsInvalidSyntax(): Unit = assertRejected("SELECT ?l WHERE { ?p ex:label }", "Invalid query")

  @Test def rejectsModifiers(): Unit = {
    assertRejected("ASK { ?p ex:label ?l }", "only SELECT")
    assertRejected("SELECT ?l FROM ex:g WHERE { ?p ex:label ?l }", "FROM")
    assertRejected("SELECT ?l WHERE { ?p ex:label ?l } OFFSET 2", "OFFSET")
    assertRejected("SELECT ?l WHERE { ?p ex:label ?l } VALUES ?l { \"Bolt\" }", "VALUES")
    assertRejected("SELECT ?l ?absent WHERE { ?p ex:label ?l }", "selecting ?absent")
    assertRejected("SELECT (?v + 1 AS ?w) WHERE { ?p ex:value ?v }", "expression")
    assertRejected("SELECT ?l WHERE { ?p ex:label ?l } ORDER BY ?p", "?p cannot be sorted")
    assertRejected("SELECT ?l WHERE { ?p ex:label ?l } ORDER BY strlen(?l)", "cannot be sorted")
  }

  @Test def rejectsAggregations(): Unit = {
    def grouped(aggregation: String, modifiers: String = "") =
      s"SELECT ?n ($aggregation AS ?a) WHERE { $Join } GROUP BY ?n $modifiers"

    Seq("COUNT(*)", "COUNT(DISTINCT ?l)", "SAMPLE(?l)", "GROUP_CONCAT(?l)", "SUM(?l + 1)")
      .foreach(aggregation => assertRejected(grouped(aggregation), "aggregation"))
    assertRejected(grouped("SUM(?l) / 2"), "expression")
    assertRejected(grouped("COUNT(?l)", "HAVING (COUNT(?l) > 1)"), "HAVING")
    assertRejected("SELECT (COUNT(?l) AS ?c) WHERE { ?p ex:label ?l }", "without GROUP BY")
    assertRejected(s"SELECT ?n WHERE { $Join } GROUP BY ?n", "without aggregation")
    assertRejected(s"SELECT ?m (COUNT(?l) AS ?c) WHERE { $Join } GROUP BY ?m", "GROUP BY ?m")
    assertRejected("SELECT (COUNT(?l) AS ?c) WHERE { ?p ex:label ?l } GROUP BY (strlen(?l) AS ?s)", "GROUP BY an expression")
  }

  @Test def rejectsTransformationsWithoutEffect(): Unit = {
    def transformed(transformation: String, pattern: String = Join) =
      s"SELECT ?l WHERE { $pattern TRANSFORM($transformation) }"

    plan(transformed("?p?m.l.toInt.scl(+1) && ?p?m.r.toInt"))
    assertRejected(transformed("?m?p.l.toInt"), "the query has none")
    assertRejected(transformed("?p?m.x.toInt"), "Malformed")
    assertRejected(transformed("?p?m.l.toInt && ?p?m.l.scl(+1)"), "Several transformations")
    assertRejected(transformed("?p?m.l.toInt", Join + " ?p ex:altProducer ?m ."), "several predicates")
    assertRejected(transformed("?p?m.l.scl(1)"), "needs an operator")
  }

  @Test def rejectsSortingByVariablesThatAreGone(): Unit = {
    assertRejected("SELECT DISTINCT ?l WHERE { ?p ex:label ?l ; ex:value ?v } ORDER BY ?v", "sorted by ?v")
    assertRejected("SELECT (COUNT(?l) AS ?c) WHERE { ?p ex:label ?l ; ex:value ?v ; ex:country ?n } GROUP BY ?n ORDER BY ?v", "not in GROUP BY")
    plan("SELECT DISTINCT * WHERE { ?p ex:label ?l ; ex:value ?v } ORDER BY ?v")
  }
}
