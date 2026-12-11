package seineshop

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object Customers {
  case class Result(customers: DataFrame, loyalty: DataFrame, web: DataFrame, emails: DataFrame)

  // Une clé de liaison ambiguë ne doit jamais dupliquer les ventes au moment de la jointure.
  def uniqueLink(df: DataFrame, source: String): DataFrame =
    df.select(col(source).as("link"), col("customer_id")).filter(col("link").isNotNull)
      .groupBy("link").agg(countDistinct("customer_id").as("n"), min("customer_id").as("customer_id"))
      .filter(col("n") === 1).drop("n")

  def build(spark: SparkSession, crm: DataFrame, web: DataFrame, out: String): Result = {
    import spark.implicits._
    val c = crm.filter(col("_corrupt_record").isNull).select(Cleaning.clean(col("id_client")).as("original_id"),
      Cleaning.clean(col("prenom")).as("first_name"), Cleaning.clean(col("nom")).as("last_name"),
      Cleaning.email(col("email")).as("email"), Cleaning.phone(col("telephone")).as("phone"),
      Cleaning.date(col("date_naissance")).as("birth_date"),
      Cleaning.postal(col("code_postal")).as("postal_code"), initcap(Cleaning.key(col("ville"))).as("city"),
      Cleaning.clean(col("carte_fidelite")).as("loyalty_id"), Cleaning.clean(col("id_web")).as("web_id"),
      lower(Cleaning.clean(col("optin_email"))).isin("oui", "o", "1", "true").as("consent"),
      Cleaning.date(col("date_inscription")).as("registered"))
      .filter(col("original_id").isNotNull)
      .withColumn("birth_date", when(col("birth_date").between("1906-01-01", "2025-12-31"), col("birth_date")))
      .withColumn("registered", when(col("registered") <= lit("2025-12-31").cast("date"), col("registered")))
      .withColumn("customer_id", sha2(concat(lit("customer:"),
        coalesce(concat(lit("email:"), col("email")), concat(lit("crm:"), col("original_id")))), 256))
      .cache()

    val loyalty = uniqueLink(c, "loyalty_id").cache()
    val webLink = uniqueLink(c, "web_id").cache()
    val emails = uniqueLink(c, "email").cache()
    val webProfiles = web.filter(col("_corrupt_record").isNull).select(
      Cleaning.clean(col("customer.web_user_id")).as("web_id"),
      Cleaning.email(col("customer.email")).as("email"),
      Cleaning.clean(col("customer.first_name")).as("first_name"),
      Cleaning.clean(col("customer.last_name")).as("last_name"),
      Cleaning.postal(coalesce(col("shipping.postal_code"), col("delivery.zip"))).as("postal_code"),
      initcap(Cleaning.key(coalesce(col("shipping.city"), col("delivery.city")))).as("city"),
      Cleaning.timestamp(coalesce(col("created_at"), col("order_ts")), "UTC").cast("date").as("registered"))
      .dropDuplicates()
    val resolved = resolveWeb(webProfiles, webLink, emails)
    val crmProfiles = c.select("customer_id", "first_name", "last_name", "email", "phone", "birth_date",
      "postal_code", "city", "consent", "registered").withColumn("priority", lit(1))
    val online = resolved.select("customer_id", "first_name", "last_name", "email", "postal_code", "city", "registered")
      .filter(col("customer_id").isNotNull)
      .withColumn("phone", lit(null).cast("string")).withColumn("birth_date", lit(null).cast("date"))
      .withColumn("consent", lit(null).cast("boolean")).withColumn("priority", lit(0))
    val profiles = crmProfiles.unionByName(online)
      .withColumn("complete", Seq("first_name", "last_name", "phone", "birth_date", "postal_code", "city")
        .map(n => col(n).isNotNull.cast("int")).reduce(_ + _))
      .withColumn("tie", sha2(to_json(struct(col("*"))), 256))
    val order = Window.partitionBy("customer_id").orderBy(col("priority").desc,
      col("registered").desc_nulls_last, col("complete").desc, col("tie"))
    val allRows = order.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    val fields = Seq("first_name", "last_name", "email", "phone", "birth_date", "postal_code", "city")
    val filled = fields.foldLeft(profiles)((df, name) =>
      df.withColumn(name, first(col(name), ignoreNulls = true).over(allRows)))
      .withColumn("consent", coalesce(min(col("consent").cast("int")).over(allRows) === 1, lit(false)))
      .withColumn("rank", row_number().over(order)).filter(col("rank") === 1)
      .select((Seq(col("customer_id")) ++ fields.map(col) :+ col("consent")): _*)
    val customers = filled.as[Model.Customer].toDF().cache()
    val ages = customers.withColumn("age", floor(months_between(lit("2026-01-01").cast("date"), col("birth_date")) / 12))
    Main.csv(Cleaning.zscore(ages, "age", Seq.empty, "age").select("customer_id", "age", "age_z", "age_outlier"),
      s"$out/quality/statistics/age")

    val names = c.withColumn("name_key", concat_ws(" ", sort_array(split(
      Cleaning.key(concat_ws(" ", col("first_name"), col("last_name"))), " "))))
      .select("customer_id", "name_key", "postal_code", "birth_date").dropDuplicates()
    val candidates = names.as("a").join(names.as("b"),
      col("a.customer_id") < col("b.customer_id") &&
        col("a.postal_code") === col("b.postal_code") && col("a.birth_date") === col("b.birth_date") &&
        levenshtein(col("a.name_key"), col("b.name_key")) <= 2)
      .select(col("a.customer_id").as("customer_a"), col("b.customer_id").as("customer_b"),
        levenshtein(col("a.name_key"), col("b.name_key")).as("distance"))
    Main.csv(candidates, s"$out/quality/identity_candidates")
    val crmCount = c.select("original_id").distinct().count()
    val goldenCount = c.select("customer_id").distinct().count()
    Main.csv(Seq((crmCount, goldenCount,
      if (crmCount == 0) 0.0 else 1.0 - goldenCount.toDouble / crmCount))
      .toDF("crm_ids", "golden_crm_ids", "merge_rate"), s"$out/quality/identity")
    c.unpersist()
    Result(customers, loyalty, webLink, emails)
  }

  def resolveWeb(df: DataFrame, web: DataFrame, emails: DataFrame): DataFrame =
    df.join(web.select(col("link").as("web_id"), col("customer_id").as("by_web")), Seq("web_id"), "left")
      .join(emails.select(col("link").as("email"), col("customer_id").as("by_email")), Seq("email"), "left")
      .withColumn("customer_id", coalesce(col("by_web"), col("by_email"),
        when(col("email").isNotNull, sha2(concat(lit("customer:email:"), col("email")), 256)),
        when(col("web_id").isNotNull, sha2(concat(lit("customer:web:"), col("web_id")), 256))))
      .drop("by_web", "by_email")
}
