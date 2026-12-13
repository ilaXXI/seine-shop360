package seineshop

import java.nio.file.{Files, Path}
import org.apache.spark.sql.{DataFrame, SparkSession}

object Main {
  case class Options(command: String, data: String = "/data", out: String = "results",
                     month: Option[String] = None, seconds: Int = 120, rate: Int = 10)

  def options(args: Array[String]): Options = {
    require(args.nonEmpty, "Commande attendue : batch, mongo, generate ou stream")
    require(Set("batch", "mongo", "generate", "stream")(args(0)), "Commande inconnue")
    require((args.length - 1) % 2 == 0, "Les options s'écrivent --nom valeur")
    args.drop(1).grouped(2).foldLeft(Options(args(0))) { (o, pair) =>
      pair(0) match {
        case "--data" => o.copy(data = pair(1))
        case "--out" => o.copy(out = pair(1))
        case "--month" =>
          java.time.YearMonth.parse(pair(1))
          o.copy(month = Some(pair(1)))
        case "--seconds" =>
          require(pair(1).toInt > 0, "--seconds doit être positif")
          o.copy(seconds = pair(1).toInt)
        case "--rate" =>
          require(pair(1).toInt > 0, "--rate doit être positif")
          o.copy(rate = pair(1).toInt)
        case name => throw new IllegalArgumentException(s"Option inconnue : $name")
      }
    }
  }

  def session(): SparkSession = {
    val spark = SparkSession.builder().appName("Seine & Shop 360").master("local[4]")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      // Spark 4 restreint les encodages par défaut ; les CSV fournis incluent du Windows-1252.
      .config("spark.sql.legacy.javaCharsets", "true")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.files.maxPartitionBytes", 64 * 1024 * 1024)
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark
  }

  def csv(df: DataFrame, path: String): Unit =
    df.coalesce(1).write.mode("overwrite").option("header", "true").option("sep", ";").csv(path)

  def text(path: String, content: String): Unit = {
    val p = Path.of(path)
    Files.createDirectories(p.getParent)
    Files.writeString(p, content)
  }

  def main(args: Array[String]): Unit = {
    val o = options(args)
    Files.createDirectories(Path.of(o.out))
    if (o.command == "generate") Streaming.generate(o)
    else {
      val spark = session()
      try o.command match {
        case "batch" => Batch.run(spark, o)
        case "mongo" => Mongo.run(spark, o)
        case "stream" => Streaming.run(spark, o)
      }
      finally spark.stop()
    }
  }
}
