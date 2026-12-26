package org.squerall

import org.junit.Assert._
import org.junit.Test

class PrestoExecutorTest {

  private val executor = new PrestoExecutor("jdbc:presto://localhost:8080")

  private def sqlWith(filter: ColumnFilter): String = {
    val source = DataSource("/product.csv", "csv", "id", Nil, Nil, Map.empty, "product")
    val query = StarQuery("?p", Seq(SourceQuery(source, Seq(SelectColumn("`label`", "p_label_ex")))), Nil, Seq(filter))
    executor.project(executor.query(query), Seq("p_label_ex"), distinct = false).toSql.split("\n").last
  }

  @Test def quotesConstants(): Unit = {
    assertEquals("WHERE p_label_ex='x'' OR ''1''=''1'", sqlWith(ColumnFilter("p_label_ex", "=", "\"x' OR '1'='1\"")))
    assertEquals("WHERE p_label_ex like '%it''s%'", sqlWith(ColumnFilter("p_label_ex", "regex", "\"%it's%\"")))
    assertEquals("WHERE p_value_ex>=4", sqlWith(ColumnFilter("p_value_ex", ">=", "4")))
  }
}
