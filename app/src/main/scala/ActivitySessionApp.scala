import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object ActivitySessionApp {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Backpacker Assignment")
      .master("local[*]")
      .getOrCreate()

    import spark.implicits._

    val inputPath = "/opt/data/raw/2019-Oct.csv"
    val outputPath = "/opt/warehouse/activity_sessions"

    val schema = StructType(Array(
      StructField("event_time", StringType, true),
      StructField("event_type", StringType, true),
      StructField("product_id", LongType, true),
      StructField("category_id", LongType, true),
      StructField("category_code", StringType, true),
      StructField("brand", StringType, true),
      StructField("price", DoubleType, true),
      StructField("user_id", LongType, true),
      StructField("user_session", StringType, true)
    ))

    val df = spark.read
      .option("header", "true")
      .schema(schema)
      .csv(inputPath)

    val dfWithTime = df
      .withColumn("event_ts", to_timestamp(col("event_time")))
      .withColumn("event_ts_kst", from_utc_timestamp(col("event_ts"), "Asia/Seoul"))
      .withColumn("event_date", to_date(col("event_ts_kst")))

    val userWindow = Window
      .partitionBy("user_id")
      .orderBy("event_ts_kst")

    val sessionWindow = userWindow.rowsBetween(
      Window.unboundedPreceding,
      Window.currentRow
    )

    val sessionizedDf = dfWithTime
      .withColumn("prev_event_ts", lag(col("event_ts_kst"), 1).over(userWindow))
      .withColumn(
        "time_diff_sec",
        unix_timestamp(col("event_ts_kst")) - unix_timestamp(col("prev_event_ts"))
      )
      .withColumn(
        "is_new_session",
        when(col("prev_event_ts").isNull, 1)
          .when(col("time_diff_sec") >= 300, 1)
          .otherwise(0)
      )
      .withColumn(
        "session_seq",
        sum(col("is_new_session")).over(sessionWindow)
      )
      .withColumn(
        "session_id",
        concat_ws("_", col("user_id"), col("session_seq"))
      )

    val finalDf = sessionizedDf.select(
      col("event_time"),
      col("event_ts_kst"),
      col("event_date"),
      col("event_type"),
      col("product_id"),
      col("category_id"),
      col("category_code"),
      col("brand"),
      col("price"),
      col("user_id"),
      col("user_session"),
      col("session_id")
    )

    finalDf.write
      .mode("overwrite")
      .partitionBy("event_date")
      .option("compression", "snappy")
      .parquet(outputPath)

    println("Parquet save completed.")

    spark.sql("DROP TABLE IF EXISTS activity_sessions")

    spark.sql(
      s"""
         |CREATE TABLE activity_sessions (
         |  event_time STRING,
         |  event_ts_kst TIMESTAMP,
         |  event_type STRING,
         |  product_id BIGINT,
         |  category_id BIGINT,
         |  category_code STRING,
         |  brand STRING,
         |  price DOUBLE,
         |  user_id BIGINT,
         |  user_session STRING,
         |  session_id STRING,
         |  event_date DATE
         |)
         |USING PARQUET
         |PARTITIONED BY (event_date)
         |LOCATION '$outputPath'
         |""".stripMargin
    )

    spark.sql("MSCK REPAIR TABLE activity_sessions")

    val wauByUser = spark.sql(
      """
        |SELECT
        |  date_trunc('week', event_date) AS week_start,
        |  COUNT(DISTINCT user_id) AS wau_by_user
        |FROM activity_sessions
        |GROUP BY date_trunc('week', event_date)
        |ORDER BY week_start
        |""".stripMargin
    )

    val wauBySession = spark.sql(
      """
        |SELECT
        |  date_trunc('week', event_date) AS week_start,
        |  COUNT(DISTINCT session_id) AS wau_by_session
        |FROM activity_sessions
        |GROUP BY date_trunc('week', event_date)
        |ORDER BY week_start
        |""".stripMargin
    )

    println("WAU by user_id")
    wauByUser.show(false)

    println("WAU by session_id")
    wauBySession.show(false)

    wauByUser.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv("/opt/warehouse/results/wau_by_user")

    wauBySession.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv("/opt/warehouse/results/wau_by_session")

    println("WAU results saved.")

    spark.stop()
  }
}