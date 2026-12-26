package org.squerall

import org.apache.spark.sql.functions.{col, udf}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.junit.Assert._
import org.junit.rules.TemporaryFolder
import org.junit.{Rule, Test}

import java.util.concurrent.atomic.AtomicInteger
import scala.annotation.meta.getter

class SparkExecutorTest {

  @(Rule@getter) val folder = new TemporaryFolder

  /** Runs a query of 60 rows, counting how many times rows are computed */
  private def assertExecutedOnce(outputPath: Option[String]): Unit = {
    val executor = new SparkExecutor("local[2]", outputPath)
    executor.prepare()
    SparkExecutorTest.computed.set(0)

    val results = executor.run(SparkExecutorTest.data)
    val first = results.first

    assertEquals(60, results.size)
    assertEquals(Results.MaxShown, first.size)
    assertEquals(Seq("value", "missing"), results.columns)
    assertEquals(Seq(0L, null), first.head)
    assertEquals(60, SparkExecutorTest.computed.get)
  }

  @Test def executesOncePrinting(): Unit = assertExecutedOnce(None)

  @Test def executesOnceWriting(): Unit = assertExecutedOnce(Some(folder.getRoot.toPath.resolve("output").toString))

  @Test def refusesToOverwriteOtherFilesBeforeExecuting(): Unit = {
    folder.newFile("precious.txt")
    try {
      new SparkExecutor("local[2]", Some(folder.getRoot.toString)).prepare()
      fail("Should have been refused")
    } catch {
      case e: SquerallException => assertTrue(e.getMessage, e.getMessage.contains("refusing to overwrite"))
    }
  }
}

object SparkExecutorTest {

  /** Spark runs in this same JVM */
  val computed = new AtomicInteger

  private def data: DataFrame = {
    val count = udf((value: Long) => { computed.incrementAndGet(); value }).asNondeterministic()
    SparkSession.active.range(60).select(count(col("id")).as("value")).selectExpr("value", "cast(null AS string) AS missing")
  }
}
