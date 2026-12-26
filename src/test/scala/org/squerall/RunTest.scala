package org.squerall

import org.junit.Assert._
import org.junit.{Rule, Test}
import org.junit.rules.TemporaryFolder

import java.nio.file.{Files => JFiles}
import scala.annotation.meta.getter
import scala.io.Source

/** Runs whole queries on Spark, over CSV files */
class RunTest {

  @(Rule@getter) val folder = new TemporaryFolder

  private val Data = Map(
    "product" -> "id,label,producer,altProducer,value\n1,Bolt,10,10,5\n2,Anvil,11,10,7\n3,Crate (big),10,11,9\n4,Driller's,12,12,1\n",
    "producer" -> "nr,name\n10,Acme\n11,Bosch\n12,Cogs\n")

  private def write(name: String, content: String): String =
    JFiles.write(folder.getRoot.toPath.resolve(name), content.getBytes("UTF-8")).toString

  private def mapping(entity: String, id: String, attributes: Seq[String]): String = {
    val predicates = attributes.map(name =>
      s"""rr:predicateObjectMap [ rr:predicate ex:$name; rr:objectMap [ rml:reference "$name" ] ]""")
    s"""<#$entity> rml:logicalSource [ rml:source "file://${folder.getRoot}/$entity"; nosql:store nosql:csv ];
       |  rr:subjectMap [ rr:template "http://ex.org/{$id}"; rr:class ex:$entity ];
       |  ${predicates.mkString(";\n  ")} .
       |""".stripMargin
  }

  /** Values of each row, in the order of SELECT */
  private def run(query: String): Seq[Seq[String]] = {
    Data.foreach { case (name, content) => write(name, content) }
    val mappings = write("mappings.ttl",
      """@prefix ex: <http://ex.org/v/> .
        |@prefix rr: <http://www.w3.org/ns/r2rml#> .
        |@prefix rml: <http://semweb.mmlab.be/ns/rml#> .
        |@prefix nosql: <http://purl.org/db/nosql#> .
        |""".stripMargin +
        mapping("product", "id", Seq("label", "producer", "altProducer", "value")) + mapping("producer", "nr", Seq("name")))
    val sources = Data.keys.map(name =>
      s"""{"type": "csv", "options": {"header": "true"}, "source": "file://${folder.getRoot}/$name", "entity": "$name"}""")
    val config = write("config", sources.mkString("""{"sources": [""", ",", "]}"))
    val output = folder.getRoot.toPath.resolve("output")

    new Run(new SparkExecutor("local[1]", Some(output.toString)))
      .application(write("query", "PREFIX ex: <http://ex.org/v/> " + query), mappings, config)

    output.toFile.listFiles.filter(_.getName.startsWith("part-")).toSeq.flatMap(file => {
      val source = Source.fromFile(file)
      try source.getLines.toList finally source.close()
    }).map(row => play.api.libs.json.Json.parse(row).as[play.api.libs.json.JsObject].fields.map(_._2).map {
      case play.api.libs.json.JsString(value) => value
      case value => value.toString
    })
  }

  private def assertResults(query: String, expected: Seq[String]*): Unit = assertEquals(expected, run(query))

  @Test def filters(): Unit =
    assertResults("SELECT ?l WHERE { ?p ex:label ?l ; ex:value ?v . FILTER(?v > 4) FILTER(?v < 6) }", Seq("Bolt"))

  @Test def filtersStringsHavingParenthesesAndQuotes(): Unit = {
    assertResults("SELECT ?v WHERE { ?p ex:label ?l ; ex:value ?v . FILTER(?l = \"Crate (big)\") }", Seq("9"))
    assertResults("SELECT ?v WHERE { ?p ex:label ?l ; ex:value ?v . FILTER(?l = \"Driller's\") }", Seq("1"))
    assertResults("SELECT ?l WHERE { ?p ex:label ?l . FILTER regex(?l, \"%(big)%\") }", Seq("Crate (big)"))
  }

  @Test def joinsAndSorts(): Unit =
    assertResults("SELECT ?n ?l WHERE { ?p a ex:product ; ex:label ?l ; ex:producer ?m . ?m ex:name ?n } ORDER BY ?n DESC(?l)",
      Seq("Acme", "Crate (big)"), Seq("Acme", "Bolt"), Seq("Bosch", "Anvil"), Seq("Cogs", "Driller's"))

  @Test def joinsWithSeveralPredicates(): Unit =
    assertResults("SELECT ?l WHERE { ?p ex:label ?l ; ex:producer ?m ; ex:altProducer ?m . ?m ex:name ?n } ORDER BY ?l",
      Seq("Bolt"), Seq("Driller's"))

  @Test def aggregates(): Unit =
    assertResults("SELECT ?n (COUNT(?l) AS ?c) WHERE { ?p ex:label ?l ; ex:producer ?m . ?m ex:name ?n } GROUP BY ?n ORDER BY ?n",
      Seq("Acme", "2"), Seq("Bosch", "1"), Seq("Cogs", "1"))

  @Test def transforms(): Unit =
    assertResults("SELECT ?n WHERE { ?p ex:label ?l ; ex:producer ?m . ?m ex:name ?n . FILTER(?l = \"Bolt\") TRANSFORM(?p?m.l.toInt.scl(+1)) }",
      Seq("Bosch"))

  @Test def limits(): Unit = {
    assertResults("SELECT ?l WHERE { ?p ex:label ?l } ORDER BY ?l LIMIT 1", Seq("Anvil"))
    assertResults("SELECT ?l WHERE { ?p ex:label ?l } LIMIT 0")
  }

  @Test def rejectsBeforeReadingAnyData(): Unit =
    try {
      new Run(new SparkExecutor("local[1]", None)).application(
        write("query", "SELECT ?l WHERE { ?p <http://ex.org/v/label> ?l, \"Bolt\" }"), "absent", "absent")
      fail("Should have been rejected")
    } catch {
      case e: SquerallException => assertTrue(e.getMessage, e.getMessage.contains("constant object"))
    }
}
