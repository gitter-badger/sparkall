package org.squerall

import com.google.common.collect.ArrayListMultimap
import com.mongodb.spark.config.ReadConfig
import com.typesafe.scalalogging.Logger
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.{AnalysisException, Column, DataFrame, SaveMode, SparkSession}
import org.squerall.Helpers._

import java.util
import java.util.regex.{Matcher, Pattern}
import scala.collection.immutable.ListMap
import scala.collection.mutable
import scala.collection.mutable.ListBuffer

class SparkExecutor(sparkURI: String, mappingsFile: String, outputPath: Option[String]) extends QueryExecutor[DataFrame] {

  val logger: Logger = Logger("Squerall")

  def getType: DataFrame = {
    val dataframe: DataFrame = null
    dataframe
  }

  def query(sources: mutable.Set[(mutable.HashMap[String, String], String, String, mutable.HashMap[String, (String, Boolean)])],
            optionsMap_entity: mutable.HashMap[String, (Map[String, String], String)],
            toJoinWith: Boolean,
            star: String,
            prefixes: Map[String, String],
            select: util.List[String],
            star_predicate_var: mutable.HashMap[(String, String), String],
            neededPredicates: mutable.Set[String],
            filters: ArrayListMultimap[String, (String, String)],
            leftJoinTransformations: (String, Array[String]),
            rightJoinTransformations: Array[String],
            joinPairs: Map[(String, String), String]
           ): (DataFrame, Integer, String) = {

    val spark = SparkSession
      .builder
      .master(sparkURI)
      .appName("Squerall").getOrCreate
    //TODO: get from the function if there is a relevant data source that requires setting config to SparkSession

    var finalDF: DataFrame = null
    var dataSource_count = 0
    var parSetId = "" // To use when subject (thus ID) is projected out in SELECT

    sources.foreach(s => {
      logger.info("NEXT SOURCE...")
      dataSource_count += 1 // in case of multiple relevant data sources to union

      val attr_predicate = s._1
      logger.info("Star: " + star)
      logger.info("Attribute_predicate: " + attr_predicate)
      val sourcePath = s._2
      val sourceType = getTypeFromURI(s._3)
      val options = optionsMap_entity(sourcePath)._1 // entity is not needed here in SparkExecutor

      // TODO: move to another class better
      var columns = getSelectColumnsFromSet(attr_predicate, omitQuestionMark(star), prefixes, select, star_predicate_var, neededPredicates, filters)

      val str = omitQuestionMark(star)

      if (select.contains(str)) {
        parSetId = getID(sourcePath, mappingsFile)
        val subject = s"$parSetId AS `$str`"
        columns = if (columns == "") subject else subject + ", " + columns
      }

      logger.info("Relevant source (" + dataSource_count + ") is: [" + sourcePath + "] of type: [" + sourceType + "]")

      logger.info(s"...from which columns ($columns) are going to be projected")
      logger.info(s"...with the following configuration options: $options")

      if (toJoinWith) { // That kind of table that is the 1st or 2nd operand of a join operation
        val id = getID(sourcePath, mappingsFile)
        logger.info(s"...is to be joined with using the ID: ${str}_id (obtained from subjectMap)")
        if (columns == "") {
          columns = id + " AS " + str + "_ID"
        } else
          columns = columns + "," + id + " AS " + str + "_ID"
      }

      logger.info("sourceType: " + sourceType)

      var df: DataFrame = null
      sourceType match {
        case "csv" => df = spark.read.options(options).csv(fileURI(sourcePath))
        case "parquet" => df = spark.read.options(options).parquet(fileURI(sourcePath))
        case "cassandra" =>
          df = spark.read.format("org.apache.spark.sql.cassandra").options(options).load
        case "elasticsearch" =>
          df = spark.read.format("org.elasticsearch.spark.sql").options(options).load
        case "mongodb" =>
          val values = options.values.toList
          val mongoConf = if (values.length == 4) makeMongoURI(values.head, values(1), values(2), values(3))
          else makeMongoURI(values.head, values(1), values(2), null)
          val mongoOptions: ReadConfig = ReadConfig(Map("uri" -> mongoConf, "partitioner" -> "MongoPaginateBySizePartitioner"))
          df = spark.read.format("com.mongodb.spark.sql").options(mongoOptions.asOptions).load
        case "jdbc" =>
          df = spark.read.format("jdbc").options(options).load()
        case "rdf" =>
          import collection.JavaConverters._
          val rdf = new NTtoDF()
          df = rdf.options(options.asJava).read(sourcePath, sparkURI).toDF()
        case _ =>
      }

      df.createOrReplaceTempView("table")

      try {
        var newDF = spark.sql("SELECT " + columns + " FROM table")

        // Transformations, on this source only: the previous ones are already transformed
        if (leftJoinTransformations != null && leftJoinTransformations._2 != null) {
          val column: String = leftJoinTransformations._1
          logger.info("Left Join Transformations: " + column + " - " + leftJoinTransformations._2.mkString("."))
          val ns_pred = get_NS_predicate(column)
          val ns = prefixes(ns_pred._1)
          val pred = ns_pred._2
          val col = str + "_" + pred + "_" + ns
          newDF = transform(newDF, col, leftJoinTransformations._2)

        }
        if (rightJoinTransformations != null && !rightJoinTransformations.isEmpty) {
          logger.info("right Join Transformations: " + rightJoinTransformations.mkString("_"))
          val col = str + "_ID"
          newDF = transform(newDF, col, rightJoinTransformations)
        }

        if (dataSource_count == 1) {
          finalDF = newDF
        } else {
          finalDF = finalDF.unionByName(newDF)
        }
      } catch {
        case ae: AnalysisException => val logger: Unit = println("ERROR: There is a mismatch between the mappings, query and/or data. " +
          "Examples: Check `rr:reference` references a correct attribute, or if you have transformations, " +
          "Check `rml:logicalSource` is the same between the TripleMap and the FunctionMap. Check if you are " +
          "SELECTing a variable used in the graph patterns. Returned error is:\n" + ae)
          System.exit(1)
      }
    })


    logger.info("- filters: " + filters + " for star " + star)

    var whereString = ""

    var nbrOfFiltersOfThisStar = 0


    filters.keySet().forEach(value => {
      val predicate = star_predicate_var.
        filter(t => t._2 == value).
        keys. // To obtain (star, predicate) pairs having as value the FILTER'ed value
        filter(t => t._1 == star).
        map(f => f._2).toList

      if (predicate.nonEmpty) {
        val ns_p = get_NS_predicate(predicate.head) // Head because only one value is expected to be attached to the same star an same (object) variable
        val column = omitQuestionMark(star) + "_" + ns_p._2 + "_" + prefixes(ns_p._1)
        logger.info("--- Filter column: " + column)

        nbrOfFiltersOfThisStar = filters.get(value).size()

        //  val conditions = filters.get(value).iterator()
        filters.get(value).forEach(operand_value => {
          logger.info("--- Operand - Value: " + operand_value)
          whereString = column + operand_value._1 + operand_value._2
          logger.info("--- WHERE string: " + whereString)

          if (operand_value._1 != "regex") {
            try {
              finalDF = finalDF.filter(whereString)
            } catch {
              case _: NullPointerException =>
                System.exit(1)
            }
          } else
            finalDF = finalDF.filter(finalDF(column).like(operand_value._2.replace("\"", "")))
          // regular expression with _ matching an arbitrary character and % matching an arbitrary sequence
        })


      }
    })


    logger.info(s"Number of filters of this star is: $nbrOfFiltersOfThisStar")

    /** *****THIS IS JUST FOR TEST****** */
    // logger.info("Number of Spark executors (JUST FOR TEST): " + spark.sparkContext.statusTracker.getExecutorInfos.length)
    // logger.info("Master URI (JUST FOR TEST): " + spark.sparkContext.master)

    (finalDF, nbrOfFiltersOfThisStar, parSetId)
  }

  def transform(df: Any, column: String, transformationsArray: Array[String]): DataFrame = {

    var ndf: DataFrame = df.asInstanceOf[DataFrame]

    transformationsArray.foreach(t => {
      logger.info("Transformation next: " + t)
      t match {
        case "toInt" =>
          logger.info("TO INT found")
          ndf = ndf.withColumn(column, ndf(column).cast(IntegerType))
        // From SO: values not castable will become null
        case s if s.startsWith("scl") =>
          val (operator, value) = getScaleParams(s)
          logger.info(s"SCL found: $operator$value")
          operator match {
            case '+' => ndf = ndf.withColumn(column, ndf(column) + value)
            case '-' => ndf = ndf.withColumn(column, ndf(column) - value)
            case '*' => ndf = ndf.withColumn(column, ndf(column) * value)
          }
        case s if s.startsWith("skp") =>
          val skipValue = getTransformationParam(s, "skp")
          logger.info("SKP found: " + skipValue)
          ndf = ndf.filter(!ndf(column).equalTo(skipValue))
        case s if s.startsWith("substit") =>
          val (valToReplace, valToReplaceWith) = getTransformationParams(s, "substit")
          logger.info(s"SUBSTIT found: $valToReplace -> $valToReplaceWith")
          ndf = ndf.withColumn(column, when(ndf(column).equalTo(valToReplace), valToReplaceWith).otherwise(ndf(column)))
        case s if s.startsWith("replc") =>
          val (valToReplace, valToReplaceWith) = getTransformationParams(s, "replc")
          logger.info(s"REPLC found: $valToReplace -> $valToReplaceWith on column: $column")
          // Plain substring replacement, so escape regular expression characters
          ndf = ndf.withColumn(column, regexp_replace(ndf(column), Pattern.quote(valToReplace), Matcher.quoteReplacement(valToReplaceWith)))
        case s if s.startsWith("prefix") =>
          val prefix = getTransformationParam(s, "prefix")
          logger.info("PREFIX found: " + prefix)
          ndf = ndf.withColumn(column, concat(lit(prefix), ndf(column)))
        case s if s.startsWith("postfix") =>
          val postfix = getTransformationParam(s, "postfix")
          logger.info("POSTFIX found: " + postfix)
          ndf = ndf.withColumn(column, concat(ndf(column), lit(postfix)))
        case _ => throw new IllegalArgumentException(s"Unknown transformation: $t")
      }
    })
    ndf
  }

  def join(joins: ArrayListMultimap[String, (String, String)], prefixes: Map[String, String], star_df: Map[String, DataFrame]): DataFrame = {
    import scala.collection.mutable.ListBuffer

    var pendingJoins = mutable.Queue[(String, (String, String))]()
    val seenDF: ListBuffer[(String, String)] = ListBuffer()
    var firstTime = true
    val join = " x "
    var jDF: DataFrame = null


    joins.entries().forEach(entry => {
      val op1 = entry.getKey
      val op2 = entry.getValue._1
      val jVal = entry.getValue._2
      // TODO: add omitQuestionMark and omit it from the next

      logger.info(s"-> GOING TO JOIN ($op1 $join $op2) USING $jVal...")

      val njVal = get_NS_predicate(jVal)
      val ns = prefixes(njVal._1)

      // it.remove()

      val df1 = star_df(op1)
      val df2 = star_df(op2)

      if (firstTime) { // First time look for joins in the join hashmap
        logger.info("...that's the FIRST JOIN")
        seenDF += ((op1, jVal))
        seenDF += ((op2, "ID"))
        firstTime = false

        // Join level 1
        try {
          jDF = df1.join(df2, df1.col(omitQuestionMark(op1) + "_" + omitNamespace(jVal) + "_" + ns).equalTo(df2(omitQuestionMark(op2) + "_ID")))
          logger.info("...done")
        } catch {
          case ae: NullPointerException => val logger = println("ERROR: No relevant source detected.")
            System.exit(1)
        }

      } else {
        val dfs_only = seenDF.map(_._1)
        logger.info(s"EVALUATING NEXT JOIN ...checking prev. done joins: $dfs_only")
        if (dfs_only.contains(op1) && !dfs_only.contains(op2)) {
          logger.info("...we can join (this direction >>)")

          val leftJVar = omitQuestionMark(op1) + "_" + omitNamespace(jVal) + "_" + ns
          val rightJVar = omitQuestionMark(op2) + "_ID"
          jDF = jDF.join(df2, jDF.col(leftJVar).equalTo(df2.col(rightJVar)))

          seenDF += ((op2, "ID"))

        } else if (!dfs_only.contains(op1) && dfs_only.contains(op2)) {
          logger.info("...we can join (this direction >>)")

          val leftJVar = omitQuestionMark(op1) + "_" + omitNamespace(jVal) + "_" + ns
          val rightJVar = omitQuestionMark(op2) + "_ID"
          jDF = df1.join(jDF, df1.col(leftJVar).equalTo(jDF.col(rightJVar)))

          seenDF += ((op1, jVal))

        } else if (!dfs_only.contains(op1) && !dfs_only.contains(op2)) {
          logger.info("...no join possible -> GOING TO THE QUEUE")
          pendingJoins.enqueue((op1, (op2, jVal)))
        } else {
          logger.info("...both sides already joined -> ADDITIONAL JOIN CONDITION")
          jDF = addJoinCondition(jDF, op1, op2, jVal, ns)
        }
      }
    })


    while (pendingJoins.nonEmpty) {
      logger.info("ENTERED QUEUED AREA: " + pendingJoins)
      val dfs_only = seenDF.map(_._1)

      val e = pendingJoins.head

      val op1 = e._1
      val op2 = e._2._1
      val jVal = e._2._2

      val njVal = get_NS_predicate(jVal)
      val ns = prefixes(njVal._1)

      logger.info(s"-> Joining ($op1 $join $op2) using $jVal...")

      val df1 = star_df(op1)
      val df2 = star_df(op2)

      if (dfs_only.contains(op1) && !dfs_only.contains(op2)) {
        val leftJVar = omitQuestionMark(op1) + "_" + omitNamespace(jVal) + "_" + ns
        val rightJVar = omitQuestionMark(op2) + "_ID"
        jDF = jDF.join(df2, jDF.col(leftJVar).equalTo(df2.col(rightJVar))) // deep-left
        //jDF = df2.join(jDF, jDF.col(leftJVar).equalTo(df2.col(rightJVar)))

        seenDF += ((op2, "ID"))
      } else if (!dfs_only.contains(op1) && dfs_only.contains(op2)) {
        val leftJVar = omitQuestionMark(op1) + "_" + omitNamespace(jVal) + "_" + ns
        val rightJVar = omitQuestionMark(op2) + "_ID"
        jDF = jDF.join(df1, df1.col(leftJVar).equalTo(jDF.col(rightJVar))) // deep-left
        //jDF = df1.join(jDF, df1.col(leftJVar).equalTo(jDF.col(rightJVar)))

        seenDF += ((op1, jVal))
      } else if (!dfs_only.contains(op1) && !dfs_only.contains(op2)) {
        pendingJoins.enqueue((op1, (op2, jVal)))
      } else {
        jDF = addJoinCondition(jDF, op1, op2, jVal, ns)
      }

      pendingJoins = pendingJoins.tail
    }

    jDF
  }

  /* Both stars are already part of the join, e.g. cycles or two predicates linking the same stars */
  private def addJoinCondition(jDF: DataFrame, op1: String, op2: String, jVal: String, ns: String): DataFrame = {
    val leftJVar = omitQuestionMark(op1) + "_" + omitNamespace(jVal) + "_" + ns
    val rightJVar = omitQuestionMark(op2) + "_ID"
    jDF.filter(jDF.col(leftJVar).equalTo(jDF.col(rightJVar)))
  }

  /* Paths without a scheme are looked up in the local HDFS */
  private def fileURI(path: String): String =
    if (path.matches("[A-Za-z][A-Za-z0-9+.-]*:/.*")) path else "hdfs://localhost:9000" + path

  def joinReordered(joins: ArrayListMultimap[String, (String, String)], prefixes: Map[String, String], star_df: Map[String, DataFrame], startingJoin: (String, (String, String)), starWeights: Map[String, Double]): DataFrame = {
    import scala.collection.JavaConverters._
    import scala.collection.mutable.ListBuffer

    val seenDF: ListBuffer[(String, String)] = ListBuffer()
    val joinSymbol = " x "
    var jDF: DataFrame = null

    val op1 = startingJoin._1
    val op2 = startingJoin._2._1
    val jVal = startingJoin._2._2
    val njVal = get_NS_predicate(jVal)
    val ns = prefixes(njVal._1)
    val df1 = star_df(op1)
    val df2 = star_df(op2)

    logger.info(s"-> DOING FIRST JOIN ($op1 $joinSymbol $op2) USING $jVal (namespace: $ns)")

    seenDF += ((op1, jVal))
    seenDF += ((op2, "ID")) // TODO: implement join var in the right side too

    // Join level 1
    val leftJVar = omitQuestionMark(op1) + "_" + omitNamespace(jVal) + "_" + ns
    val rightJVar = omitQuestionMark(op2) + "_ID"
    jDF = df1.join(df2, df1.col(leftJVar).equalTo(df2(rightJVar)))

    joins.remove(startingJoin._1, (startingJoin._2._1, startingJoin._2._2))

    logger.info("...done!")

    var joinsMap: Map[(String, String), String] = Map()
    joins.entries().asScala.foreach(jj => {
      joinsMap += (jj.getKey, jj.getValue._1) -> jj.getValue._2
    })

    val seenDF1: mutable.Set[(String, String)] = mutable.Set()
    for (s <- seenDF) {
      seenDF1 += s
    }

    logger.info("joinsMap: " + joinsMap)
    while (joinsMap.asJava.size() > 0) {

      val dfs_only = seenDF.map(_._1)
      logger.info(s"-> Looking for join(s) that join(s) with: $dfs_only")

      var joinable: Map[(String, String), String] = Map() // or Map()

      joinsMap.foreach(entry => {
        val op1 = entry._1._1
        val op2 = entry._1._2
        val jVal = entry._2

        if (dfs_only.contains(op1) || dfs_only.contains(op2)) {
          joinable += ((op1, op2) -> jVal)
          joinsMap -= ((op1, op2))
        }
      })


      logger.info("Found those: " + joinable)

      var weighedJoins: Map[(String, (String, String), String), Double] = Map()

      joinable.foreach(jj => {
        val op1 = jj._1._1
        val op2 = jj._1._2
        val jVal = jj._2

        if (dfs_only.contains(op1) && !dfs_only.contains(op2)) {
          logger.info(s"...getting weight of join variable $op2")

          weighedJoins += (op1, (op2, jVal), "op2") -> starWeights(op2)

        } else if (!dfs_only.contains(op1) && dfs_only.contains(op2)) {
          logger.info(s"...getting weight of join variable $op1")

          weighedJoins += (op1, (op2, jVal), "op1") -> starWeights(op1)
        }
      })


      // Sort joins by their weight on the joining side
      logger.info(s"weighedJoins: $weighedJoins")

      val sortedWeighedJoins = ListMap(weighedJoins.toSeq.sortWith(_._2 > _._2): _*)

      logger.info(s"sortedWeighedJoins: $sortedWeighedJoins")

      sortedWeighedJoins.foreach(s => {
        val op1 = s._1._1
        val op2 = s._1._2._1
        val jVal = s._1._2._2
        val njVal = get_NS_predicate(jVal)
        val ns = prefixes(njVal._1)
        val joinSide = s._1._3

        val df1 = star_df(op1)
        val df2 = star_df(op2)

        logger.info(s"---- $op1 -- $op2 -- $joinSide -- $jVal")

        if (joinSide.equals("op2")) {
          logger.info("...we can join (this direction >>) ")

          val leftJVar = omitQuestionMark(op1) + "_" + omitNamespace(jVal) + "_" + ns
          val rightJVar = omitQuestionMark(op2) + "_ID"

          logger.info(s"$leftJVar XXX $rightJVar")
          jDF = jDF.join(df2, jDF.col(leftJVar).equalTo(df2.col(rightJVar)))

          seenDF += ((op2, "ID"))
        } else if (joinSide.equals("op1")) {
          logger.info("...we can join (this direction <<) ")

          val leftJVar = omitQuestionMark(op1) + "_" + omitNamespace(jVal) + "_" + ns
          val rightJVar = omitQuestionMark(op2) + "_ID"
          jDF = df1.join(jDF, df1.col(leftJVar).equalTo(jDF.col(rightJVar)))

          seenDF += ((op1, jVal))
        }
      })


      logger.info(s"-> Fully joined: $seenDF \n")
    }

    jDF
  }

  def project(jDF: Any, columnNames: Seq[String], distinct: Boolean): DataFrame = {
    if (!distinct)
      jDF.asInstanceOf[DataFrame].select(columnNames.head, columnNames.tail: _*)
    else
      jDF.asInstanceOf[DataFrame].select(columnNames.head, columnNames.tail: _*).distinct()
  }

  def schemaOf(jDF: DataFrame): Unit = {
    jDF.printSchema()
  }

  def count(jDF: DataFrame): Long = {
    jDF.count()
  }

  def orderBy(jDF: Any, direction: String, variable: String): DataFrame = {
    logger.info("ORDERING...")

    if (direction != "-1") { // Jena: 1 ASC, -1 DESC, -2 no direction given, i.e. ASC
      jDF.asInstanceOf[DataFrame].orderBy(asc(variable))
    } else {
      jDF.asInstanceOf[DataFrame].orderBy(desc(variable))
    }
  }

  def groupBy(jDF: Any, groupBys: (ListBuffer[String], mutable.Set[(String, String)])): DataFrame = {

    val groupByVars = groupBys._1
    val aggregationFunctions = groupBys._2

    val cols: ListBuffer[Column] = ListBuffer()

    groupByVars.foreach(gbv => {
      cols += col(gbv)
    })
    logger.info("aggregationFunctions: " + aggregationFunctions)

    val aggSet: mutable.Set[(String, String)] = mutable.Set()

    aggregationFunctions.foreach(af => {
      aggSet += ((af._1, af._2))
    })
    val aa = aggSet.toList
    val newJDF: DataFrame = jDF.asInstanceOf[DataFrame]
      .groupBy(cols: _*)
      .agg(aa.head, aa.tail: _*)

    // df.groupBy("department").agg(max("age"), sum("expense"))
    // ("o_price_cbo","sum"),("o_price_cbo","max")
    // newJDF.printSchema()

    newJDF
  }

  def limit(jDF: Any, limitValue: Int): DataFrame = jDF.asInstanceOf[DataFrame].limit(limitValue)

  def run(jDF: Any): Unit = {
    this.show(jDF)
  }

  def show(jDF: Any): Unit = {
    val df = jDF.asInstanceOf[DataFrame]

    outputPath.foreach(path => {
      checkOverwritable(df.sparkSession, path)
      df.coalesce(1).write.mode(SaveMode.Overwrite)
        .option("mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
        .json(path)
    })

    df.take(50).foreach(x => println(x))
    println(s"Number of results: ${df.count()}")
  }

  /* Writing replaces the whole output directory, so only accept one that is new, empty or holds previous results */
  private def checkOverwritable(spark: SparkSession, path: String): Unit = {
    val output = new Path(path)
    val fs = output.getFileSystem(spark.sparkContext.hadoopConfiguration)
    if (fs.exists(output)) {
      val isPreviousOutput = fs.getFileStatus(output).isDirectory && fs.listStatus(output).forall(f => {
        val name = f.getPath.getName
        f.isFile && (name == "_SUCCESS" || name.matches("part-.*\\.json") || name.matches("\\..*\\.crc"))
      })
      if (!isPreviousOutput)
        throw new IllegalArgumentException(s"Output path '$path' holds other files than previous results, refusing to overwrite it")
    }
  }
}
