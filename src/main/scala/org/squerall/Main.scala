package org.squerall

object Main {

  private val Usage = "Usage: Main <query file> <mappings file> <config file> <Spark master | Presto JDBC URL> " +
    "<reorder joins: r|n, currently ignored> <engine: s|p> [output directory, Spark only]"

  def main(args: Array[String]): Unit = args match {
    case Array(queryFile, mappingsFile, configFile, executorUri, _, engine, rest@_*) if engine == "s" || engine == "p" =>
      // Without an output directory, results are only printed
      val run =
        if (engine == "s") new Run(new SparkExecutor(executorUri, rest.headOption))
        else new Run(new PrestoExecutor(executorUri))

      try run.application(queryFile, mappingsFile, configFile)
      catch {
        case e: SquerallException => fail(s"ERROR: ${e.getMessage}")
      }
    case _ => fail(Usage)
  }

  private def fail(message: String): Unit = {
    System.err.println(message)
    sys.exit(1)
  }
}
