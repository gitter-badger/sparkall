package org.squerall

import com.google.common.collect.ArrayListMultimap
import com.typesafe.scalalogging.Logger
import org.apache.jena.query.{QueryExecutionFactory, QueryFactory}

import java.util
import scala.collection.mutable

/**
 * Created by mmami on 26.07.17.
 */

object Helpers {

  val logger: Logger = Logger("Squerall")

  def invertMap(prolog: util.Map[String, String]): Map[String, String] = {
    var star_df: Map[String, String] = Map.empty
    prolog.keySet().forEach(key => {
      star_df += (prolog.get(key) -> key)
    })
    star_df
  }

  def omitQuestionMark(str: String): String = str.replace("?", "")


  def omitNamespace(URI: String): String = {
    val URIBits = URI.replace("<", "")
      .replace(">", "")
      .replace("#", "/")
      .split("/")
    URIBits(URIBits.length - 1)
  }

  def getNamespaceFromURI(): String = {
    "" // TODO: create
  }

  def getTypeFromURI(typeURI: String): String = {
    val dataType = typeURI.split("#") // from nosql ns

    dataType(dataType.length - 1)
  }

  def getSelectColumnsFromSet(pred_attr: mutable.HashMap[String, String],
                              star: String,
                              prefixes: Map[String, String],
                              select: util.List[String],
                              star_predicate_var: mutable.HashMap[(String, String), String],
                              neededPredicates: mutable.Set[String],
                              filters: ArrayListMultimap[String, (String, String)]
                             ): String = {

    var columns = ""
    var i = 0

    for (v <- pred_attr) {
      val attr = v._2
      val ns_predicate = Helpers.get_NS_predicate(v._1)

      val ns_predicate_bits = ns_predicate
      val NS = ns_predicate_bits._1
      val predicate = ns_predicate_bits._2

      val objVar = star_predicate_var(("?" + star, "<" + NS + predicate + ">"))

      logger.info("-> Variable: " + objVar + " exists in WHERE, is it in SELECT? " + select.contains(objVar.replace("?", "")))

      if (neededPredicates.contains(v._1)) {
        val c = " `" + attr + "` AS `" + star + "_" + predicate + "_" + prefixes(NS) + "`"

        if (i == 0) columns += c else columns += "," + c
        i += 1
      }

      if (filters.keySet().contains(objVar)) {
        val c = " `" + attr + "` AS `" + star + "_" + predicate + "_" + prefixes(NS) + "`"

        if (!columns.contains(c)) { // if the column has already been added from the SELECT predicates
          if (i == 0) columns += c else columns += "," + c
          i += 1
        }

      }
    }

    println("columnscolumnscolumns: " + columns)

    columns
  }

  def get_NS_predicate(predicateURI: String): (String, String) = {

    val url = predicateURI.replace("<", "").replace(">", "")
    val URIBits = url.split("/")

    var pred = ""
    if (predicateURI.contains("#")) {
      pred = URIBits(URIBits.length - 1).split("#")(1) // like: http://www.w3.org/2000/01/[rdf-schema#label]
    } else {
      pred = URIBits(URIBits.length - 1)
    }

    val ns = url.replace(pred, "")

    (ns, pred)
  }

  def getID(sourcePath: String, mappingsFile: String): String = {
    val getID = "PREFIX rml: <http://semweb.mmlab.be/ns/rml#>" +
      "PREFIX rr: <http://www.w3.org/ns/r2rml#>" +
      "PREFIX foaf: <http://xmlns.com/foaf/spec/>" +
      "SELECT ?t WHERE {" +
      "?mp rml:logicalSource ?ls . " +
      "?ls rml:source \"" + sourcePath + "\" . " +
      "?mp rr:subjectMap ?sm . " +
      "?sm rr:template ?t " +
      "}"


    import org.apache.jena.riot.RDFDataMgr
    val model = RDFDataMgr.loadModel(mappingsFile)
    var id = ""

    val query1 = QueryFactory.create(getID)
    val qe1 = QueryExecutionFactory.create(query1, model)
    val results1 = qe1.execSelect()
    while (results1.hasNext) {
      val soln1 = results1.nextSolution()
      val template = soln1.get("t").toString

      val templateBits = template.split("/")
      id = templateBits(templateBits.length - 1).replace("{", "").replace("}", "")
    }

    id
  }

  def makeMongoURI(uri: String, database: String, collection: String, options: String): String = {
    if (options == null)
      s"mongodb://$uri/$database.$collection"
    else
      s"mongodb://$uri/$database.$collection?$options"
    //mongodb://db1.example.net,db2.example.net:27002,db3.example.net:27003/?db_name&replicaSet=YourReplicaSetName
    //mongodb://172.18.160.16,172.18.160.17,172.18.160.18/db.offer?replicaSet=mongo-rs
  }

  /* Extracts the parameter(s) of a transformation, e.g. scl(+61) -> +61 */
  def getTransformationParam(transformation: String, name: String): String =
    transformation.trim.stripPrefix(name).trim.stripPrefix("(").stripSuffix(")").replace("\"", "").trim

  /* Extracts the two parameters of a transformation, e.g. substit(a,b) -> (a, b) */
  def getTransformationParams(transformation: String, name: String): (String, String) = {
    val params = getTransformationParam(transformation, name).split(",", 2).map(_.trim)
    if (params.length != 2)
      throw new IllegalArgumentException(s"Transformation '$transformation' needs two parameters, e.g. $name(old,new)")
    (params(0), params(1))
  }

  /* Extracts the operator and operand of a scale transformation, e.g. scl(+61) -> (+, 61) */
  def getScaleParams(transformation: String): (Char, Int) = {
    val param = getTransformationParam(transformation, "scl").stripPrefix("_")
    if (!param.matches("[+\\-*]\\s*\\d+"))
      throw new IllegalArgumentException(s"Transformation '$transformation' needs an operator (+, - or *) and an integer, e.g. scl(+123)")
    (param.charAt(0), param.substring(1).trim.toInt)
  }

  def getFunctionFromURI(URI: String): String = {
    val functionName = URI match {
      case "http://users.ugent.be/~bjdmeest/function/grel.ttl#scale" => "scl"
      case "http://users.ugent.be/~bjdmeest/function/grel.ttl#substitute" => "substit"
      case "http://users.ugent.be/~bjdmeest/function/grel.ttl#skip" => "skp"
      case "http://users.ugent.be/~bjdmeest/function/grel.ttl#replace" => "replc"
      case "http://users.ugent.be/~bjdmeest/function/grel.ttl#prefix" => "prefix"
      case "http://users.ugent.be/~bjdmeest/function/grel.ttl#postfix" => "postfix"
      case "http://users.ugent.be/~bjdmeest/function/grel.ttl#toInt" => "toInt"
      case _ => ""
    }

    functionName
  }
}
