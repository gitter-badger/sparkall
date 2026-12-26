package org.squerall

import java.sql.{DriverManager, ResultSet}

/** @param prestoUri JDBC URL, e.g. jdbc:presto://localhost:8080 */
class PrestoExecutor(prestoUri: String) extends QueryExecutor[DataQueryFrame] with Logging {

  private val MaxShownRows = 20

  override def query(star: StarQuery): DataQueryFrame =
    DataQueryFrame(
      selects = star.sources.map(query => SubSelect(star.star, tableOf(query.source), query.columns)),
      transformations = star.transformations.map(t => t.column -> t.transformations).toMap,
      filters = star.filters.map(filter =>
        s"${filter.column}${if (filter.isRegex) " like " else filter.operator}${quoted(filter.value)}"))

  /** Presto quotes strings with ' instead of " */
  private def quoted(constant: String): String = constant.replace("'", "''").replace("\"", "'")

  private def tableOf(source: DataSource): String = {
    import source.options

    source.sourceType match {
      case "csv" | "parquet" => s"hive.default.${source.entity}"
      case "cassandra" => s"cassandra.${options("keyspace")}.${options("table")}"
      case "mongodb" => s"mongodb.${options("database")}.${options("collection")}"
      case "jdbc" => // TODO: currently JDBC is only MySQL, improve this
        // Get only the database from the URL, e.g. jdbc:mysql://localhost:3306/db?useUnicode=true
        val database = options("url").split("/")(3).split("\\?")(0)
        s"mysql.$database.${options("dbtable")}"
      case other => throw new SquerallException(s"Presto cannot read '${source.path}', of type '$other'")
    }
  }

  override def join(joins: Seq[Join], dataByStar: Map[String, DataQueryFrame]): DataQueryFrame = {
    val frames = dataByStar.values.toSeq
    DataQueryFrame(
      selects = frames.flatMap(_.selects),
      transformations = frames.flatMap(_.transformations).toMap,
      joins = Join.connected(joins),
      filters = frames.flatMap(_.filters))
  }

  override def project(data: DataQueryFrame, columns: Seq[String], distinct: Boolean): DataQueryFrame =
    data.copy(projection = columns, distinct = distinct)

  override def orderBy(data: DataQueryFrame, columns: Seq[SortColumn]): DataQueryFrame = data.copy(orderBy = columns)

  override def groupBy(data: DataQueryFrame, groupBy: GroupBy): DataQueryFrame = data.copy(groupBy = groupBy.columns)

  override def limit(data: DataQueryFrame, size: Int): DataQueryFrame = data.copy(limit = Some(size))

  override def run(data: DataQueryFrame): Unit = {
    val sql = data.toSql
    logger.info(s"\nQuery:\n$sql")

    val connection = DriverManager.getConnection(prestoUri, "presto_user", null)
    try show(connection.createStatement.executeQuery(sql))
    catch {
      case e: Exception => e.printStackTrace()
    } finally connection.close()
  }

  private def show(results: ResultSet): Unit = {
    val metadata = results.getMetaData
    val columns = 1 to metadata.getColumnCount

    println(s"\nResults (showing first $MaxShownRows):")
    println(columns.map(metadata.getColumnName).mkString("", " |", " |"))
    Iterator.continually(results).takeWhile(_.next).take(MaxShownRows)
      .foreach(row => logger.info(columns.map(row.getString).mkString("|", "|", "|")))
  }
}
