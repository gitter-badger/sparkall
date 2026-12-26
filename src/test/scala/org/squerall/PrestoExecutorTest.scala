package org.squerall

import org.junit.Assert._
import org.junit.Test

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.sql.{Connection, Driver, DriverManager, ResultSet, ResultSetMetaData, SQLException, Statement}
import scala.reflect.ClassTag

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

  /** Implements the given methods only */
  private def stub[T](methods: PartialFunction[String, Any])(implicit tag: ClassTag[T]): T =
    Proxy.newProxyInstance(getClass.getClassLoader, Array(tag.runtimeClass), new InvocationHandler {
      override def invoke(proxy: Any, method: Method, arguments: Array[AnyRef]): AnyRef =
        methods.applyOrElse(method.getName, (name: String) => throw new UnsupportedOperationException(name)).asInstanceOf[AnyRef]
    }).asInstanceOf[T]

  /** Runs a query on a fake database. Returns its results, and how many times it was executed and closed */
  private def runOn(rows: => ResultSet): (Results, Int, Int) = {
    var (executed, closed) = (0, 0)
    lazy val statement = stub[Statement] { case "executeQuery" => executed += 1; rows }
    lazy val connection = stub[Connection] {
      case "createStatement" => statement
      case "close" => closed += 1; null
    }
    val driver = stub[Driver] {
      case "connect" => connection
      case "acceptsURL" => true
      case "toString" => "fake driver"
      case "hashCode" => 1
      case "equals" => true
    }

    DriverManager.registerDriver(driver)
    try {
      val executor = new PrestoExecutor("jdbc:fake")
      executor.prepare()
      val results =
        try executor.run(DataQueryFrame(projection = Seq("name")))
        finally assertEquals(1, closed)
      (results, executed, closed)
    } finally DriverManager.deregisterDriver(driver)
  }

  @Test def readsAllTheResultsOnce(): Unit = {
    var read = 0
    val metadata = stub[ResultSetMetaData] {
      case "getColumnCount" => 1
      case "getColumnName" => "name"
    }
    val (results, executed, _) = runOn(stub[ResultSet] {
      case "getMetaData" => metadata
      case "next" => read += 1; read <= 60
      case "getString" => s"row $read"
    })

    assertEquals(1, executed)
    assertEquals(61, read) // The last one says that there are no more
    assertEquals(60, results.size)
    assertEquals(Seq("name"), results.columns)
    assertEquals((1 to Results.MaxShown).map(i => Seq(s"row $i")), results.first)
  }

  @Test def failsWhenPrestoDoes(): Unit =
    try {
      runOn(throw new SQLException("Error executing query", new RuntimeException("Failed to connect")))
      fail("Should have failed")
    } catch {
      case e: SquerallException => assertEquals("Presto failed: Error executing query (Failed to connect)", e.getMessage)
    }
}
