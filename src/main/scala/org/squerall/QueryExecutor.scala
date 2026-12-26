package org.squerall

/** Computes queries over data sets of type T */
trait QueryExecutor[T] {

  /** Collects the data of one star */
  def query(star: StarQuery): T

  /** Joins the data of several stars */
  def join(joins: Seq[Join], dataByStar: Map[String, T]): T

  def project(data: T, columns: Seq[String], distinct: Boolean): T

  def orderBy(data: T, columns: Seq[SortColumn]): T

  def groupBy(data: T, groupBy: GroupBy): T

  def limit(data: T, size: Int): T

  /** Computes the results and shows some of them */
  def run(data: T): Unit
}
