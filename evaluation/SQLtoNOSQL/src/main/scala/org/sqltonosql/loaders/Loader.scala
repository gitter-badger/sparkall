package org.sqltonosql.loaders

import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Row, SparkSession}

import java.sql.Date

/** Loads the tables of BSBM SQL dumps into other data sources */
object Loader {

  private val OfferSchema = schema(
    "_id" -> IntegerType, // instead of nr, to benefit from indexing
    "product" -> IntegerType,
    "producer" -> IntegerType,
    "vendor" -> IntegerType,
    "price" -> DoubleType,
    "validFrom" -> DateType,
    "validTo" -> DateType,
    "deliveryDays" -> IntegerType,
    "offerWebpage" -> StringType,
    "publisher" -> IntegerType,
    "publishDate" -> DateType)

  private val ProductSchema = schema(
    "nr" -> IntegerType,
    "label" -> StringType,
    "comment" -> StringType,
    "producer" -> IntegerType,
    "propertyNum1" -> IntegerType,
    "propertyNum2" -> IntegerType,
    "propertyNum3" -> IntegerType,
    "propertyNum4" -> IntegerType,
    "propertyNum5" -> IntegerType,
    "propertyNum6" -> IntegerType,
    "propertyTex1" -> StringType,
    "propertyTex2" -> StringType,
    "propertyTex3" -> StringType,
    "propertyTex4" -> StringType,
    "propertyTex5" -> StringType,
    "propertyTex6" -> StringType,
    "publisher" -> IntegerType,
    "publishDate" -> DateType)

  private val PersonSchema = schema(
    "nr" -> IntegerType,
    "name" -> StringType,
    "mbox_sha1sum" -> StringType,
    "country" -> StringType,
    "publisher" -> IntegerType,
    "publishDate" -> DateType)

  private val ReviewSchema = schema(
    "nr" -> IntegerType,
    "product" -> IntegerType,
    "producer" -> IntegerType,
    "person" -> IntegerType,
    "reviewDate" -> DateType,
    "title" -> StringType,
    "text" -> StringType,
    "language" -> StringType,
    "rating1" -> IntegerType,
    "rating2" -> IntegerType,
    "rating3" -> IntegerType,
    "rating4" -> IntegerType,
    "publisher" -> IntegerType,
    "publishDate" -> DateType)

  /** Loads offers into MongoDB */
  def offer(inputPath: String, url: String, database: String, collection: String): Unit = withSpark { spark =>
    println(s"MongoDB: $url + $database + $collection")

    val offers = readDump(spark, inputPath, "offer", OfferSchema)
    offers.show()
    offers.write.format("mongodb")
      .option("connection.uri", s"mongodb://$url/$database.$collection")
      .option("database", database)
      .option("collection", collection)
      .mode("overwrite")
      .save()
  }

  /** Loads products into an existing table of Cassandra */
  def product(inputPath: String, keyspace: String, table: String): Unit = withSpark { spark =>
    println(s"Cassandra: $keyspace + $table")
    spark.conf.set("spark.sql.catalog.productCat", "com.datastax.spark.connector.datasource.CassandraCatalog")

    val products = readDump(spark, inputPath, "product", ProductSchema)
    products.writeTo(s"productCat.$keyspace.$table").append()
    products.show()
  }

  /** Writes persons to CSV */
  def person(inputPath: String, outputPath: String): Unit = withSpark { spark =>
    println(s"CSV: $outputPath")
    readDump(spark, inputPath, "person", PersonSchema).write.option("header", "true").csv(outputPath)
  }

  /** Writes reviews to Parquet */
  def review(inputPath: String, outputPath: String): Unit = withSpark { spark =>
    println(s"Parquet: $outputPath")
    readDump(spark, inputPath, "review", ReviewSchema).write.parquet(outputPath)
  }

  private def withSpark(load: SparkSession => Unit): Unit = {
    val spark = SparkSession.builder.master("local[*]").appName("SQL dump to NoSQL Loader").getOrCreate
    spark.sparkContext.setLogLevel("ERROR")
    try load(spark) finally spark.stop()
  }

  private def schema(columns: (String, DataType)*): StructType =
    StructType(columns.map { case (name, dataType) => StructField(name, dataType) })

  /** Reads lines like: INSERT INTO `person` VALUES (1,'Ann',...),(2,'Bob',...); */
  private def readDump(spark: SparkSession, inputPath: String, table: String, schema: StructType): DataFrame = {
    val prefixLength = s"INSERT INTO `$table` VALUES (".length
    val types = schema.map(_.dataType)

    val rows = spark.sparkContext.textFile(inputPath)
      .filter(_.contains("INSERT INTO"))
      .flatMap(_.drop(prefixLength).dropRight(2).split("\\),\\("))
      .map(row => Row.fromSeq(row.split(",").toSeq.zip(types).map { case (value, dataType) => parse(value, dataType) }))

    spark.createDataFrame(rows, schema)
  }

  private def parse(value: String, dataType: DataType): Any = dataType match {
    case IntegerType => if (value == "null") -1 else value.toInt
    case DoubleType => value.toDouble
    case DateType => Date.valueOf(value.replace("'", ""))
    case _ => value
  }
}
