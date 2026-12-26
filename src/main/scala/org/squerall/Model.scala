package org.squerall

/** FILTER of the query, e.g. FILTER(?price > 10) -> (?price, >, 10) */
case class Filter(variable: String, operator: String, value: String)

/** Aggregation of a column, e.g. (offer_price_bsbm, sum) */
case class Aggregate(column: String, function: String) {
  /** Name of the resulting column */
  def resultColumn: String = s"$function($column)"
}

case class GroupBy(columns: Seq[String], aggregates: Seq[Aggregate])

case class SortColumn(name: String, ascending: Boolean)

/** Join of the objects of a predicate of the left star with the subjects of the right star */
case class Join(left: String, right: String, predicate: String, leftColumn: String) {
  def rightColumn: String = Naming.idColumn(right)

  def involves(star: String): Boolean = left == star || right == star
}

object Join {
  /** Reorders joins so that each one, bar the first, involves a star that a previous one has already joined */
  def connected(joins: Seq[Join]): Seq[Join] = {
    @scala.annotation.tailrec
    def loop(ordered: Vector[Join], joined: Set[String], pending: Seq[Join]): Seq[Join] =
      if (pending.isEmpty) ordered
      else pending.indexWhere(join => joined(join.left) || joined(join.right)) match {
        case -1 => throw new SquerallException(s"No join connects ${pending.mkString(", ")} to the other stars")
        case next =>
          val join = pending(next)
          loop(ordered :+ join, joined + join.left + join.right, pending.patch(next, Nil, 1))
      }

    loop(Vector.empty, joins.headOption.map(_.left).toSet, joins)
  }
}

/** Function that the mappings apply to the objects of a predicate, or to the subjects if there is no predicate */
case class MappedFunction(predicate: Option[String], transformation: String)

/**
 * Data source relevant to a star.
 *
 * @param attributes  attribute that each predicate of the star is mapped to
 * @param idAttribute attribute that the subjects are made of
 */
case class DataSource(path: String,
                      sourceType: String,
                      idAttribute: String,
                      attributes: Seq[(String, String)],
                      functions: Seq[MappedFunction],
                      options: Map[String, String],
                      entity: String)

/** Selected attribute, quoted with '`' where needed, and the column it becomes */
case class SelectColumn(expression: String, alias: String)

case class SourceQuery(source: DataSource, columns: Seq[SelectColumn])

case class ColumnFilter(column: String, operator: String, value: String) {
  def isRegex: Boolean = operator == "regex"

  /** Pattern of a regex filter, where _ matches any character and % any sequence of them */
  def likePattern: String = value.replace("\"", "")
}

case class ColumnTransformation(column: String, transformations: Seq[Transformation])

/** All that is needed to collect the data of one star, sources being union-ed */
case class StarQuery(star: String,
                     sources: Seq[SourceQuery],
                     transformations: Seq[ColumnTransformation],
                     filters: Seq[ColumnFilter])
