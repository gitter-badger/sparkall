package org.sqltonosql

import com.fasterxml.jackson.databind.ObjectMapper
import io.gatling.jsonpath.JsonPath
import org.sqltonosql.loaders.Loader

import java.io.File

/**
 * Loads a BSBM SQL dump into the data source that the config file of Squerall declares for its entity.
 *
 * Arguments: SQL dump, entity (Offer, Product, Review or Person), config file. See evaluation/ folder for an example
 */
object Main {

  // Used when running without arguments, e.g. from an IDE
  private val DefaultArgs = Array("/home/sali/data/input/04Product.sql", "Product", "/home/sali/root/input/config")

  def main(args: Array[String]): Unit = (if (args.isEmpty) DefaultArgs else args) match {
    case Array(sqlDump, entity, configFile) => load(sqlDump, entity, configFile)
    case _ =>
      System.err.println("Usage: Main <SQL dump> <Offer|Product|Review|Person> <config file>")
      sys.exit(1)
  }

  private def load(sqlDump: String, entity: String, configFile: String): Unit = {
    val config = new ObjectMapper().readTree(new File(configFile))

    def setting(path: String): String =
      JsonPath.query(s"$$.sources[?(@.entity == '$entity')].$path", config).map(_.toList) match {
        case Right(List(value)) => value.asText
        case _ => throw new IllegalArgumentException(s"Expected exactly one '$path' for the entity $entity in $configFile")
      }

    entity match {
      case "Offer" =>
        Loader.offer(sqlDump, setting("options.url"), setting("options.database"), setting("options.collection"))
      case "Product" => Loader.product(sqlDump, setting("options.keyspace"), setting("options.table"))
      case "Review" => Loader.review(sqlDump, setting("source"))
      case "Person" => Loader.person(sqlDump, setting("source"))
      case _ => throw new IllegalArgumentException(s"Unknown entity: $entity")
    }
  }
}
