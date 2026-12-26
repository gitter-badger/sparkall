package org.squerall

/** Computes queries over data sets of type T */
trait QueryExecutor[T] {

  /** Whatever has to be done once before a query, which is not a part of its execution time */
  def prepare(): Unit

  /** Collects the data of one star */
  def query(star: StarQuery): T

  /** Joins the data of several stars */
  def join(joins: Seq[Join], dataByStar: Map[String, T]): T

  def project(data: T, columns: Seq[String], distinct: Boolean): T

  def orderBy(data: T, columns: Seq[SortColumn]): T

  def groupBy(data: T, groupBy: GroupBy): T

  def limit(data: T, size: Int): T

  /** Executes the query, only once, until its last result */
  def run(data: T): Results
}

/** Number of rows and first ones. Computed on demand, as it may need reading what the query has written */
class Results(val columns: Seq[String], countRows: => Long, firstRows: => Seq[Seq[Any]]) {
  lazy val size: Long = countRows
  lazy val first: Seq[Seq[Any]] = firstRows
}

object Results {
  /** How many rows are shown, whatever the executor */
  val MaxShown = 50
}
