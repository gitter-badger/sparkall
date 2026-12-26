package org.squerall

import com.typesafe.scalalogging.Logger
import org.apache.commons.lang3.time.StopWatch
import org.squerall.Helpers._

import scala.collection.JavaConverters._
import scala.collection.mutable

/**
 * Created by mmami on 26.01.17.
 */
class Run[A](executor: QueryExecutor[A]) {

  private var finalDataSet: A = _

  def application(queryFile: String, mappingsFile: String, configFile: String): Unit = {

    val logger = Logger("Squerall")

    // 1. Read SPARQL query
    logger.info("Starting QUERY ANALYSIS")

    val queryString = scala.io.Source.fromFile(queryFile)
    var query = try queryString.mkString finally queryString.close()

    println(s"Going to execute the query: \n$query")

    // 'SPARQL' Transformations
    var transformExist = false
    var transformationsInLine = ""

    if (query.contains("TRANSFORM")) {
      // Stop at the parenthesis closing TRANSFORM, others may follow, e.g. ORDER BY DESC(?x)
      val start = query.indexOf("TRANSFORM") + 9
      var depth = 0
      val end = query.indexWhere(c => {
        if (c == '(') depth += 1 else if (c == ')') depth -= 1
        c == ')' && depth == 0
      }, start)
      if (end == -1) throw new IllegalArgumentException("TRANSFORM clause has unbalanced parentheses")

      transformationsInLine = query.substring(start, end) // E.g. ?k?a.toInt && ?a?l.r.toInt.scl(_+61)
      query = query.replace("TRANSFORM" + transformationsInLine + ")", "") // TRANSFORM is not defined in Jena, so remove
      transformExist = true
    }

    // 2. Extract star-shaped BGPs
    val qa = new QueryAnalyser(query)

    val stars = qa.getStars
    val starsNbr = stars._1.size

    // Create a map between the variable and its star and predicate URL [variable -> (star,predicate)]
    // Need e.g. to create the column to 'SQL ORDER BY' from 'SPARQL ORDER BY'
    var variablePredicateStar: Map[String, (String, String)] = Map()
    stars._1.foreach(v => {
      val star = v._1
      val predicate_variable_set = v._2
      predicate_variable_set.foreach(pv => {
        val predicate = pv._1
        val variable = pv._2
        variablePredicateStar += (variable -> (star, predicate))
      })

    })


    logger.info(s"Predicate Star: $variablePredicateStar")

    val prefixes = qa.getPrefixes
    val (select, distinct) = qa.getProject
    val filters = qa.getFilters
    val orderBys = qa.getOrderBy
    val groupBys = qa.getGroupBy(variablePredicateStar, prefixes)

    var limit: Int = 0
    if (qa.hasLimit) limit = qa.getLimit

    logger.info("Predicates per star:")

    // Build ((s,p) -> o) map to check later if predicates appearing in WHERE actually appear also in SELECT
    val star_predicate_var = stars._2 // TODO: assuming no (star,predicate) with two vars?
    logger.info("star_predicate_var: " + star_predicate_var)

    // 3. Generate plan of joins
    logger.info("PLAN GENERATION & MAPPINGS")
    val pl = new Planner(stars._1)
    val pln = pl.generateJoinPlan
    val joins = pln._1
    val joinedToFlag = pln._2
    val joinedFromFlag = pln._3
    val joinPairs = pln._4

    checkStarsConnected(stars._1.keySet.toSet, joinPairs.keySet)

    // 4. Check mapping file
    logger.info("---> MAPPING CONSULTATION")

    val mappers = new Mapper(mappingsFile)
    val results = mappers.findDataSources(stars._1, configFile)

    val neededPredicates = pl.getNeededPredicates(star_predicate_var, joins, select, groupBys, prefixes)
    val neededPredicatesAll = neededPredicates._1 // all predicates used
    val neededPredicatesSelect = neededPredicates._2 // only projected out predicates

    logger.info("--> Needed predicates all: " + neededPredicatesAll)

    var star_df: Map[String, A] = Map()
    var starNbrFilters: Map[String, Integer] = Map()

    var starDataTypesMap: Map[String, mutable.Set[String]] = Map()
    var parsetIDs: Map[String, String] = Map() // Used when subject variables are projected out

    logger.info("---> GOING NOW TO COLLECT DATA")

    results.foreach(s => {
      val star = s._1
      logger.info("star: " + star)
      val dataSources = s._2
      val options = s._3

      val dataTypes = dataSources.map(d => d._3)

      // 'Mappings' transformations
      dataSources.foreach(ds => {
        val transformations = ds._4
        if (transformations.nonEmpty)
          transformExist = true
        transformations.foreach(t => {
          logger.info("Visiting transformation related to predicate: " + t._1 + " =  " + t._2)
          val fncParamBits = t._2._1.split(" ")
          val fncName = fncParamBits(0)
          var fncParam = ""

          if (fncParamBits.size > 2) { // E.g., skip producerID 2
            fncParam = fncParamBits.drop(2).mkString(",")
          } // otherwise, it's 1 parameter, e.g., toInt producerID

          val IDorNot = t._2._2
          // The left join operand is a predicate, the right one is an ID (see QueryAnalyser.getTransformations)
          val lOrR = if (IDorNot) "r" else "l"

          // Construct the in-line transformation declarations (like 'SPARQL' transformations)
          joinPairs.keys.foreach(
            x => if (!IDorNot && Helpers.omitQuestionMark(star) == x._1 && joinPairs(x) == t._1) { // Case of predicate transformations
              if (transformationsInLine != "") transformationsInLine += " && "
              transformationsInLine += s"?${x._1}?${x._2}.$lOrR.${Helpers.getFunctionFromURI(fncName)}"
              if (fncParam != "")
                transformationsInLine += s"($fncParam)"
            } else if (IDorNot && Helpers.omitQuestionMark(star) == x._2) { // Case of ID transformations
              if (transformationsInLine != "") transformationsInLine += " && "
              transformationsInLine += s"?${x._1}?${x._2}.$lOrR.${Helpers.getFunctionFromURI(fncName)}"
              if (fncParam != "")
                transformationsInLine += s"($fncParam)"
            }
          )
        })
      })


      if (transformationsInLine != "")
        logger.info(s"Transformations found (inline): $transformationsInLine")

      starDataTypesMap += (star -> dataTypes)

      logger.info("Getting DF relevant to the star: " + star)

      // Transformations
      var leftJoinTransformations: (String, Array[String]) = null
      var rightJoinTransformations: Array[String] = null
      if (transformExist && transformationsInLine.trim.nonEmpty) {
        val (transmap_left, transmap_right) = qa.getTransformations(transformationsInLine)

        val str = omitQuestionMark(star)
        if (transmap_left.keySet.contains(str)) {
          // Get with whom there is a join
          val rightOperand = transmap_left(str)._1
          val ops = transmap_left(str)._2

          // Get the predicate of the join
          val joinLeftPredicate = joinPairs((str, rightOperand))
          leftJoinTransformations = (joinLeftPredicate, ops)
          logger.info("Transform (left) on predicate " + joinLeftPredicate + " using " + ops.mkString("_"))
        }

        if (transmap_right.keySet.contains(str)) {
          rightJoinTransformations = transmap_right(str)
          logger.info("Transform (right) ID using " + rightJoinTransformations.mkString("..."))
        }
      }

      // TODO: the else block looks like not being reached, check it
      if (joinedToFlag.contains(star) || joinedFromFlag.contains(star)) {
        val (ds, numberOfFiltersOfThisStar, parsetID) = executor.query(dataSources, options, toJoinWith = true, star, prefixes, select, star_predicate_var, neededPredicatesAll, filters, leftJoinTransformations, rightJoinTransformations, joinPairs)

        if (parsetID != "")
          parsetIDs += (star -> parsetID)

        star_df += (star -> ds) // DataFrame representing a star

        starNbrFilters += star -> numberOfFiltersOfThisStar

        logger.info("join...with ParSet schema: " + ds)
        //ds.printSchema() // SEE WHAT TO DO HERE TO SHOW BACK THE SCHEMA - MOVE IN SPARKEXECUTOR
      } else if (!joinedToFlag.contains(star) && !joinedFromFlag.contains(star)) {

        val (ds, numberOfFiltersOfThisStar, parsetID) = executor.query(dataSources, options, toJoinWith = false, star, prefixes, select, star_predicate_var, neededPredicatesAll, filters, leftJoinTransformations, rightJoinTransformations, joinPairs)

        //ds.printSchema() // SEE WHAT TO DO HERE TO SHOW BACK THE SCHEMA - MOVE IN SPARKEXECUTOR

        if (parsetID != "")
          parsetIDs += (star -> parsetID)

        star_df += (star -> ds) // DataFrame representing a star

        starNbrFilters += star -> numberOfFiltersOfThisStar

        logger.info("single...with ParSet schema: " + ds)
      }
    })


    logger.info("QUERY EXECUTION starting...*/")
    logger.info(s"DataFrames: $star_df")

    if (starsNbr > 1) {
      logger.info(s"- Here are the (Star, ParSet) pairs:")
      logger.info("Join Pairs: " + joinPairs)

      if (starsNbr > 1) logger.info(s"- Here are join pairs: $joins") else logger.info("No join detected.")
      logger.info(s"- Number of predicates per star: $starNbrFilters ")

      val starWeights = pl.sortStarsByWeight(starDataTypesMap, starNbrFilters, configFile)
      logger.info(s"- Stars weighted (performance + nbr of filters): $starWeights \n")

      val sortedScoredJoins = pl.reorder(joins, starWeights)
      logger.info(s"- Sorted scored joins: $sortedScoredJoins")
      val startingJoin = sortedScoredJoins.head

      // Convert starting join to: (leftStar, (rightStar, joinVar)) so we can remove it from $joins
      var firstJoin: (String, (String, String)) = null

      joins.entries().asScala.foreach(j => {
        if (j.getKey == startingJoin._1._1 && j.getValue._1 == startingJoin._1._2)
          firstJoin = startingJoin._1._1 -> (startingJoin._1._2, j.getValue._2)
      })
      logger.info(s"- Starting join: $firstJoin \n")

      // Final global join
      finalDataSet = executor.join(joins, prefixes, star_df)

      //finalDataSet.asInstanceOf[DataFrame].printSchema()

      // finalDataSet = executor.joinReordered(joins, prefixes, star_df, firstJoin, starWeights)
    } else {
      logger.info(s" Single star query")
      finalDataSet = star_df.head._2
    }

    // Project out columns from the final global join results
    var columnNames = Seq[String]()
    logger.info(s"--> Needed predicates select: $neededPredicatesSelect")

    neededPredicatesSelect.foreach(i => {
      val star = i._1
      val ns_predicate = i._2
      val bits = get_NS_predicate(ns_predicate)

      val selected_predicate = omitQuestionMark(star) + "_" + bits._2 + "_" + prefixes(bits._1) // TODO: this is recurrent, need to create a (helping) method for it
      columnNames = columnNames :+ selected_predicate
    })


    // Add subjects

    parsetIDs.foreach(i => {
      val star = i._1
      columnNames = columnNames :+ s"${omitQuestionMark(star)}"
    })


    if (groupBys != null) {
      logger.info(s"groupBys: $groupBys")
      finalDataSet = executor.groupBy(finalDataSet, groupBys)

      // Add aggregation columns to the final project ones
      groupBys._2.foreach(gb => {
        logger.info("-> Add to Project list:" + gb._2)
        columnNames = columnNames :+ gb._2 + "(" + gb._1 + ")"
      })
    }

    logger.info(s"--> SELECTED column names: $columnNames") // TODO: check the order of PROJECT and ORDER-BY

    var orderByList: Set[(String, String)] = Set()

    if (orderBys != null) {
      logger.info(s"orderBys: $orderBys")

      orderBys.foreach(o => {
        val orderDirection = o._1
        val str = variablePredicateStar(o._2)._1
        val vr = variablePredicateStar(o._2)._2
        val ns_p = get_NS_predicate(vr)
        val column = omitQuestionMark(str) + "_" + ns_p._2 + "_" + prefixes(ns_p._1)
        orderByList += ((column, orderDirection))
      })


      logger.info(s"ORDER BY list: $orderByList (1 ASC, -1 DESC, -2 default i.e. ASC)")
    }

    def sort(): Unit = orderByList.foreach(o => finalDataSet = executor.orderBy(finalDataSet, o._2, o._1))

    // DISTINCT does not preserve order, so sort after it whenever the sorting columns are still there
    val sortLast = distinct && orderByList.forall(o => columnNames.contains(o._1))

    logger.info("|__ Has distinct? " + distinct)
    if (!sortLast) sort()
    finalDataSet = executor.project(finalDataSet, columnNames, distinct)
    if (sortLast) sort()

    if (limit > 0)
      finalDataSet = executor.limit(finalDataSet, limit)

    val stopwatch: StopWatch = new StopWatch
    stopwatch start()

    executor.run(finalDataSet)

    stopwatch stop()

    val timeTaken = stopwatch.getTime

    println(s"Time taken solely by the actual query execution: $timeTaken")
  }

  /* Joins can only be computed if every star is reachable from the others. Fail early otherwise */
  private def checkStarsConnected(stars: Set[String], joinPairs: Iterable[(String, String)]): Unit = {
    val names = stars.map(omitQuestionMark)
    var reached = names.take(1)
    var previousSize = 0
    while (reached.size != previousSize) {
      previousSize = reached.size
      reached ++= joinPairs.filter(j => reached.contains(j._1) || reached.contains(j._2)).flatMap(j => Seq(j._1, j._2))
    }

    val unreached = names -- reached
    if (unreached.nonEmpty)
      throw new UnsupportedOperationException("Query not supported: no join connects " +
        s"${unreached.map("?" + _).mkString(", ")} to ${reached.map("?" + _).mkString(", ")}")
  }
}
