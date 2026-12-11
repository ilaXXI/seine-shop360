package seineshop

import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{ArrayType, MapType, StructType}

object Quality {
  def report(df: DataFrame, root: String, source: String, stage: String,
             rules: Map[String, Column] = Map.empty): Unit = {
    val path = s"$root/quality/$source/$stage"
    println(s"Profilage $source / $stage : comptages, statistiques et distributions…")
    // On expose aussi les champs imbriqués dans le rapport, sans exploser les tableaux.
    def flatten(schema: StructType, prefix: String = ""): Seq[Column] = schema.fields.toSeq.flatMap { f =>
      val name = if (prefix.isEmpty) f.name else s"$prefix.${f.name}"
      f.dataType match {
        case s: StructType => flatten(s, name)
        case _: ArrayType | _: MapType => Seq(to_json(col(name)).as(name.replace('.', '_')))
        case _ => Seq(col(name).as(name.replace('.', '_')))
      }
    }
    val flat = df.select(flatten(df.schema): _*).cache()
    try {
      val total = flat.count()
      val aggregates = flat.columns.toSeq.flatMap { name =>
        val c = col(name)
        Seq(
          sum(when(Cleaning.clean(c).isNull, 1L).otherwise(0L)).as(s"${name}_missing"),
          countDistinct(c).as(s"${name}_distinct"),
          min(c).cast("string").as(s"${name}_min"),
          max(c).cast("string").as(s"${name}_max"))
      }
      val stats = flat.agg(aggregates.head, aggregates.tail: _*).first()
      import df.sparkSession.implicits._
      val columns = flat.columns.toSeq.map { name =>
        val n = Option(stats.getAs[java.lang.Long](s"${name}_missing")).fold(0L)(_.longValue)
        (name, total, n, if (total == 0) 0.0 else n.toDouble / total,
          stats.getAs[Long](s"${name}_distinct"),
          Option(stats.getAs[String](s"${name}_min")), Option(stats.getAs[String](s"${name}_max")))
      }.toDF("column", "rows", "missing", "missing_rate", "cardinality", "min", "max")
      Main.csv(columns, s"$path/columns")
      val duplicates = total - flat.dropDuplicates().count()
      val syntaxRule = if (df.columns.contains("_corrupt_record"))
        Map("invalid_syntax" -> col("_corrupt_record").isNotNull) else Map.empty[String, Column]
      val violations = (syntaxRule ++ rules).toSeq.sortBy(_._1).map { case (name, invalid) =>
        (name, df.filter(invalid).count())
      }
      Main.csv((Seq("rows" -> total, "exact_duplicates" -> duplicates) ++ violations)
        .toDF("rule", "count"), s"$path/rules")
      // Dix modalités les plus fréquentes par champ ; les taux utilisent toutes les lignes.
      val distributions = flat.columns.toSeq.map { name =>
        flat.groupBy(col(name).cast("string").as("value")).count()
          .orderBy(col("count").desc, col("value").asc_nulls_first).limit(10)
          .withColumn("column", lit(name)).select("column", "value", "count")
      }.reduce(_.unionByName(_))
      Main.csv(distributions, s"$path/distributions")
      println(s"Qualité $source / $stage : $total lignes, $duplicates doublons exacts")
    } finally flat.unpersist()
  }
}
