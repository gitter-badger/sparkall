package org.squerall

import java.sql.{Connection, DriverManager, SQLException}
import scala.collection.mutable.ArrayBuffer

/** @param prestoUri JDBC URL, e.g. jdbc:presto://localhost:8080 */
class PrestoExecutor(prestoUri: String) extends QueryExecutor[DataQueryFrame] with Logging {

  private lazy val connection: Connection = failingClearly(DriverManager.getConnection(prestoUri, "presto_user", null))

  override def prepare(): Unit = connection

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

  override def run(data: DataQueryFrame): Results = {
    val sql = data.toSql
    logger.info(s"\nQuery:\n$sql")

    try failingClearly {
      val rows = connection.createStatement.executeQuery(sql)
      val metadata = rows.getMetaData
      val columns = 1 to metadata.getColumnCount

      // Presto sends the results while computing them, so the query only ends with the last one
      val first = ArrayBuffer.empty[Seq[Any]]
      var size = 0L
      while (rows.next()) {
        if (size < Results.MaxShown) first += columns.map(rows.getString)
        size += 1
      }
      new Results(columns.map(metadata.getColumnName), size, first)
    } finally connection.close()
  }

  private def failingClearly[R](action: => R): R =
    try action
    catch {
      case e: SQLException =>
        // E.g. Error executing query (Failed to connect to localhost)
        val cause = Option(e.getCause).flatMap(cause => Option(cause.getMessage)).filterNot(e.getMessage.contains(_))
        throw new SquerallException(s"Presto failed: ${e.getMessage}${cause.fold("")(" (" + _ + ")")}", e)
    }
}
