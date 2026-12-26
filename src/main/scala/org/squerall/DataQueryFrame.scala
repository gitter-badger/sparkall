package org.squerall

import org.squerall.Transformation._

/** Selection from one source of a star */
case class SubSelect(star: String, table: String, columns: Seq[SelectColumn])

/** Description of a query, to be executed as a single SQL statement of Presto */
case class DataQueryFrame(selects: Seq[SubSelect] = Nil,
                          transformations: Map[String, Seq[Transformation]] = Map.empty,
                          joins: Seq[Join] = Nil,
                          filters: Seq[String] = Nil,
                          groupBy: Seq[String] = Nil,
                          projection: Seq[String] = Nil,
                          distinct: Boolean = false,
                          orderBy: Seq[SortColumn] = Nil,
                          limit: Option[Int] = None) {

  import DataQueryFrame._

  /** Transformed columns, by name */
  private lazy val transformed: Map[String, SqlExpression] =
    (for {
      select <- selects
      column <- select.columns
      columnTransformations <- transformations.get(column.alias)
    } yield column.alias -> transform(expressionOf(column), columnTransformations)).toMap

  def toSql: String = {
    val clauses = Seq(
      s"SELECT${if (distinct) " distinct" else ""} ${projection.mkString(",")} FROM ($from\n)",
      clause("WHERE ", filters, " AND ").replace("\"", "'"),
      clause("GROUP BY ", groupBy, ","),
      clause("ORDER BY ", orderBy.map(column => s"${column.name} ${if (column.ascending) "ASC" else "DESC"}"), ","),
      clause("limit ", limit.toSeq, "")
    )
    clauses.filter(_.nonEmpty).mkString("\n")
  }

  private def from: String =
    if (joins.isEmpty) selects.map(_.star).distinct.map(table).mkString
    else {
      val first = joins.head.left
      val (sql, _) = joins.foldLeft((table(first), Set(first))) { case ((sql, joined), join) =>
        // Once both tables are there, extend the last ON
        val newTable = Seq(join.left, join.right).find(!joined(_))
        val next = newTable.fold("\nAND")(star => s"\nJOIN${table(star)}\nON")
        (s"$sql$next ${condition(join)}", joined ++ newTable)
      }
      sql
    }

  /** Several relevant sources of the same star are union-ed */
  private def table(star: String): String = {
    val subSelects = selects.filter(_.star == star).map(select => {
      val columns = select.columns.map(column =>
        s"${transformed.get(column.alias).fold(expressionOf(column))(_.sql)} AS ${column.alias}")
      s"SELECT ${columns.mkString(",")} FROM ${select.table}"
    })
    s"\n(${subSelects.mkString(" UNION ALL ")}) AS ${Naming.omitQuestionMark(star)}"
  }

  /** Presto does not compare varchar with other types, so cast whenever only one side became varchar */
  private def condition(join: Join): String = {
    def isVarchar(column: String): Boolean = transformed.get(column).exists(_.isVarchar)

    def side(star: String, column: String, other: String): String = {
      val name = s"${Naming.omitQuestionMark(star)}.$column"
      if (isVarchar(other) && !isVarchar(column)) s"cast($name AS VARCHAR)" else name
    }

    s"${side(join.left, join.leftColumn, join.rightColumn)}=${side(join.right, join.rightColumn, join.leftColumn)}"
  }
}

object DataQueryFrame {

  private case class SqlExpression(sql: String, isVarchar: Boolean) {
    def asVarchar: String = if (isVarchar) sql else s"cast($sql AS varchar)"
  }

  private def clause(keyword: String, items: Seq[Any], separator: String): String =
    if (items.isEmpty) "" else items.mkString(keyword, separator, "")

  /** Presto does not support '`' */
  private def expressionOf(column: SelectColumn): String = column.expression.replace("`", "")

  private def quote(value: String): String = "'" + value.replace("'", "''") + "'"

  /** Each transformation wraps the expression resulting from the previous ones */
  private def transform(column: String, transformations: Seq[Transformation]): SqlExpression =
    transformations.foldLeft(SqlExpression(column, isVarchar = false))((previous, transformation) => {
      val varchar = previous.asVarchar
      transformation match {
        case ToInt => SqlExpression(s"cast(${previous.sql} AS integer)", isVarchar = false)
        case Scale(operator, operand) => previous.copy(sql = s"(${previous.sql} $operator $operand)")
        case Skip(value) => SqlExpression(s"nullif($varchar, ${quote(value)})", isVarchar = true) // NULL never joins
        case Substitute(value, replacement) =>
          SqlExpression(s"CASE WHEN $varchar = ${quote(value)} THEN ${quote(replacement)} ELSE $varchar END", isVarchar = true)
        case Replace(substring, replacement) =>
          SqlExpression(s"replace($varchar, ${quote(substring)}, ${quote(replacement)})", isVarchar = true)
        case Prefix(prefix) => SqlExpression(s"concat(${quote(prefix)}, $varchar)", isVarchar = true)
        case Postfix(postfix) => SqlExpression(s"concat($varchar, ${quote(postfix)})", isVarchar = true)
      }
    })
}
