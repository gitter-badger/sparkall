package org.squerall

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.{AnalysisException, DataFrame, Row, SaveMode, SparkSession}
import org.squerall.Transformation._

import java.util.regex.{Matcher, Pattern}
import scala.collection.JavaConverters._

/** @param outputPath where to write all the results, in JSON format. Without it, they are only printed */
class SparkExecutor(sparkUri: String, outputPath: Option[String]) extends QueryExecutor[DataFrame] with Logging {

  // TODO: set the config that a relevant data source may require
  private lazy val spark: SparkSession = SparkSession.builder.master(sparkUri).appName("Squerall").getOrCreate

  override def prepare(): Unit = {
    spark
    outputPath.foreach(checkOverwritable)
  }

  override def query(star: StarQuery): DataFrame = {
    // Transform each source on its own, before the union
    val united = star.sources.map(collect(_, star.transformations)).reduce(_ unionByName _)

    star.filters.foldLeft(united)((data, filter) =>
      if (filter.isRegex) data.filter(data(filter.column).like(filter.likePattern))
      else data.filter(s"${filter.column}${filter.operator}${filter.value}"))
  }

  private def collect(query: SourceQuery, transformations: Seq[ColumnTransformation]): DataFrame = {
    val columns = query.columns.map(column => s"${column.expression} AS `${column.alias}`")
    logger.info(s"Reading [${query.source.path}] of type [${query.source.sourceType}], selecting: $columns")

    val data = read(query.source)
    try transformations.foldLeft(data.selectExpr(columns: _*))(transform)
    catch {
      case e: AnalysisException => throw new SquerallException(
        "There is a mismatch between the mappings, query and/or data. " +
          "Examples: Check `rr:reference` references a correct attribute, or if you have transformations, " +
          "Check `rml:logicalSource` is the same between the TripleMap and the FunctionMap. Check if you are " +
          s"SELECTing a variable used in the graph patterns. Returned error is:\n$e", e)
    }
  }

  private def read(source: DataSource): DataFrame = {
    import source.options

    source.sourceType match {
      case "csv" => spark.read.options(options).csv(fileUri(source.path))
      case "parquet" => spark.read.options(options).parquet(fileUri(source.path))
      case "cassandra" => spark.read.format("org.apache.spark.sql.cassandra").options(options).load()
      case "elasticsearch" => spark.read.format("org.elasticsearch.spark.sql").options(options).load()
      case "mongodb" =>
        spark.read.format("mongodb")
          .option("connection.uri", mongoUri(options))
          .option("database", options("database"))
          .option("collection", options("collection"))
          .option("partitioner", "com.mongodb.spark.sql.connector.read.partitioner.PaginateBySizePartitioner")
          .load()
      case "jdbc" => spark.read.format("jdbc").options(options).load()
      case "rdf" => new NTtoDF().options(options.asJava).read(source.path, sparkUri).toDF()
      case other => throw new SquerallException(s"Spark cannot read '${source.path}', of type '$other'")
    }
  }

  /** Paths without a scheme are looked up in the local HDFS */
  private def fileUri(path: String): String =
    if (path.matches("[A-Za-z][A-Za-z0-9+.-]*:/.*")) path else s"hdfs://localhost:9000$path"

  /** E.g. mongodb://172.18.160.16,172.18.160.17/db.offer?replicaSet=mongo-rs */
  private def mongoUri(options: Map[String, String]): String = {
    val parameters = options.get("options").filter(_.nonEmpty).fold("")("?" + _)
    s"mongodb://${options("url")}/${options("database")}.${options("collection")}$parameters"
  }

  private def transform(data: DataFrame, columnTransformation: ColumnTransformation): DataFrame = {
    val name = columnTransformation.column
    logger.info(s"Transforming $name with ${columnTransformation.transformations}")

    columnTransformation.transformations.foldLeft(data)((data, transformation) => {
      val column = data(name)
      transformation match {
        case ToInt => data.withColumn(name, column.cast(IntegerType)) // Values not castable become null
        case Scale('+', operand) => data.withColumn(name, column + operand)
        case Scale('-', operand) => data.withColumn(name, column - operand)
        case Scale(_, operand) => data.withColumn(name, column * operand)
        case Skip(value) => data.filter(!column.equalTo(value))
        case Substitute(value, replacement) =>
          data.withColumn(name, when(column.equalTo(value), replacement).otherwise(column))
        case Replace(substring, replacement) =>
          // Plain substring replacement, so escape regular expression characters
          data.withColumn(name, regexp_replace(column, Pattern.quote(substring), Matcher.quoteReplacement(replacement)))
        case Prefix(prefix) => data.withColumn(name, concat(lit(prefix), column))
        case Postfix(postfix) => data.withColumn(name, concat(column, lit(postfix)))
      }
    })
  }

  override def join(joins: Seq[Join], dataByStar: Map[String, DataFrame]): DataFrame = {
    val ordered = Join.connected(joins)
    val first = ordered.head.left

    val (result, _) = ordered.foldLeft((dataByStar(first), Set(first))) { case ((data, joined), join) =>
      logger.info(s"Joining ${join.left} with ${join.right} using ${join.predicate}")

      val next =
        if (!joined(join.right)) {
          val right = dataByStar(join.right)
          data.join(right, data(join.leftColumn) === right(join.rightColumn))
        } else if (!joined(join.left)) {
          val left = dataByStar(join.left)
          data.join(left, left(join.leftColumn) === data(join.rightColumn))
        } else // Both are already joined, e.g. cycles or two predicates linking the same stars
          data.filter(data(join.leftColumn) === data(join.rightColumn))
      (next, joined + join.left + join.right)
    }
    result
  }

  override def project(data: DataFrame, columns: Seq[String], distinct: Boolean): DataFrame = {
    val projected = data.select(columns.head, columns.tail: _*)
    if (distinct) projected.distinct() else projected
  }

  override def orderBy(data: DataFrame, columns: Seq[SortColumn]): DataFrame =
    data.orderBy(columns.map(column => if (column.ascending) asc(column.name) else desc(column.name)): _*)

  override def groupBy(data: DataFrame, groupBy: GroupBy): DataFrame = {
    val aggregates = groupBy.aggregates.map(aggregate => aggregate.column -> aggregate.function)
    data.groupBy(groupBy.columns.map(col): _*).agg(aggregates.head, aggregates.tail: _*)
  }

  override def limit(data: DataFrame, size: Int): DataFrame = data.limit(size)

  override def run(data: DataFrame): Results = outputPath match {
    case Some(path) =>
      data.coalesce(1).write.mode(SaveMode.Overwrite)
        .option("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
        .json(path)

      // Read the results back instead of executing the query again
      val written = spark.read.schema(data.schema).json(path)
      resultsOf(data, written.count(), written.take(Results.MaxShown))
    case None =>
      val rows = data.collect()
      resultsOf(data, rows.length, rows.take(Results.MaxShown))
  }

  private def resultsOf(data: DataFrame, countRows: => Long, firstRows: => Array[Row]): Results =
    new Results(data.columns, countRows, firstRows.map(_.toSeq))

  /** Writing replaces the whole output directory, so only accept one that is new, empty or holds previous results */
  private def checkOverwritable(path: String): Unit = {
    val output = new Path(path)
    val fs = output.getFileSystem(spark.sparkContext.hadoopConfiguration)

    def isPreviousOutput: Boolean = fs.getFileStatus(output).isDirectory && fs.listStatus(output).forall(file => {
      val name = file.getPath.getName
      file.isFile && (name == "_SUCCESS" || name.matches("part-.*\\.json") || name.matches("\\..*\\.crc"))
    })

    if (fs.exists(output) && !isPreviousOutput)
      throw new SquerallException(s"Output path '$path' holds other files than previous results, refusing to overwrite it")
  }
}
