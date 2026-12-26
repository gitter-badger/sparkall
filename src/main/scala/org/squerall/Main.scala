package org.squerall

import org.apache.spark.sql.DataFrame

object Main extends App {

  if (args.length < 6) {
    System.err.println("Usage: Main <query file> <mappings file> <config file> <Spark master | Presto JDBC URL> " +
      "<reorder joins: r|n> <engine: s|p> [output directory, Spark only]")
    System.exit(1)
  }

  var queryFile = args(0)
  val mappingsFile = args(1)
  val configFile = args(2)
  val executorID = args(3)
  val reorderJoin = args(4)
  val queryEngine = args(5)
  // Optional: without it, results are only printed
  val outputPath: Option[String] = if (args.length > 6) Some(args(6)) else None

  if (queryEngine == "s") { // Spark as query engine
    val executor: SparkExecutor = new SparkExecutor(executorID, mappingsFile, outputPath)
    val run = new Run[DataFrame](executor)
    run.application(queryFile, mappingsFile, configFile)
  } else if (queryEngine == "p") { // Presto as query engine
    val executor: PrestoExecutor = new PrestoExecutor(executorID, mappingsFile)
    val run = new Run[DataQueryFrame](executor)
    run.application(queryFile, mappingsFile, configFile)
  }
}
