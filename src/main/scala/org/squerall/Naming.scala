package org.squerall

/** Conventions translating SPARQL names (variables and IRIs) to column names */
object Naming {

  /** How a query spells `rdf:type` once parsed, see [[QueryAnalyser]] */
  val RdfType = "a"

  /** E.g. ?product -> product */
  def omitQuestionMark(variable: String): String = variable.stripPrefix("?")

  /** Splits an IRI after its last '/' or '#', e.g. <http://schema.org/Offer> -> (http://schema.org/, Offer) */
  def splitIri(iri: String): (String, String) = {
    val bare = iri.stripPrefix("<").stripSuffix(">")
    bare.splitAt(math.max(bare.lastIndexOf('/'), bare.lastIndexOf('#')) + 1)
  }

  /** Column holding the objects of a predicate, e.g. (?product, rdfs:label) -> product_label_rdfs */
  def predicateColumn(star: String, predicate: String, prefixes: Map[String, String]): String = {
    val (namespace, name) = splitIri(predicate)
    val prefix = prefixes.getOrElse(namespace,
      throw new SquerallException(s"The query declares no prefix for the namespace '$namespace' of $predicate"))
    s"${omitQuestionMark(star)}_${name}_$prefix"
  }

  /** Column holding the subjects of a star that is joined, e.g. ?product -> product_ID */
  def idColumn(star: String): String = s"${omitQuestionMark(star)}_ID"
}
