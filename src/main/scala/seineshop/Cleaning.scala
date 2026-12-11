package seineshop

import java.text.Normalizer
import java.util.Locale
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object Cleaning {
  val missing = Seq("", "n/a", "na", "null", "none", "-", "inconnu", "unknown")
  def clean(c: Column): Column =
    when(c.isNull || lower(trim(c.cast("string"))).isin(missing: _*), lit(null).cast("string"))
      .otherwise(trim(c.cast("string")))

  val key = udf((s: String) => Option(s).map { v =>
    Normalizer.normalize(v, Normalizer.Form.NFD).replaceAll("\\p{M}", "")
      .toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9 ]", " ").trim.replaceAll("\\s+", " ")
  }.orNull)

  def email(c: Column): Column = {
    val e = lower(clean(c))
    when(e.rlike("^[^\\s@]+@[^\\s@]+\\.[^\\s@]+$"), e)
  }
  def postal(c: Column): Column = when(clean(c).rlike("^\\d{1,5}$"), lpad(clean(c), 5, "0"))
  def sku(c: Column): Column = {
    val s = regexp_replace(upper(clean(c)), "^SKU[-_ ]?", "")
    when(s.rlike("^\\d{1,8}$") && s.try_cast("long") > 0, lpad(s.try_cast("long").cast("string"), 8, "0"))
  }
  def number(c: Column): Column =
    regexp_replace(regexp_replace(clean(c), "[€\\s\\u00a0]", ""), ",", ".").try_cast("decimal(18,4)")
  def money(c: Column): Column = number(c).cast(Model.money)
  def phone(c: Column): Column = {
    val p = regexp_replace(clean(c), "[^0-9+]", "")
    when(p.rlike("^0[1-9][0-9]{8}$"), concat(lit("+33"), substring(p, 2, 9)))
      .when(p.rlike("^(\\+33|0033)[1-9][0-9]{8}$"), regexp_replace(p, "^0033", "+33"))
  }

  // Les dates avec fuseau et les epochs désignent déjà un instant. Les autres sont locales.
  def timestamp(c: Column, localZone: String): Column = {
    val s = clean(c)
    val local = coalesce(
      try_to_timestamp(s, lit("yyyy-MM-dd HH:mm:ss")),
      try_to_timestamp(s, lit("dd/MM/yyyy HH:mm:ss")),
      try_to_timestamp(s, lit("dd/MM/yyyy HH:mm")),
      try_to_timestamp(s, lit("yyyy-MM-dd'T'HH:mm:ss")),
      try_to_timestamp(s, lit("yyyy-MM-dd")))
    when(s.rlike("^\\d{13}$"), timestamp_millis(s.try_cast("long")))
      .when(s.rlike("(Z|[+-]\\d{2}:\\d{2})$"), try_to_timestamp(s))
      .otherwise(to_utc_timestamp(local, localZone))
  }
  def date(c: Column): Column = coalesce(
    try_to_timestamp(clean(c), lit("yyyy-MM-dd")),
    try_to_timestamp(clean(c), lit("dd/MM/yyyy"))).cast("date")

  def products(raw: DataFrame): DataFrame = {
    val category = key(col("categorie"))
    val canonicalCategory = when(category === "maison", "Maison")
      .when(category.isin("sport", "sports"), "Sport")
      .when(category.isin("high tech", "hightech"), "High-tech")
      .when(category.isin("textile", "mode"), "Textile").otherwise("Non classe")
    val prices = raw.filter(col("_corrupt_record").isNull)
      .select(sku(col("sku")).as("sku"), clean(col("libelle")).as("label"),
      clean(col("marque")).as("brand"), canonicalCategory.as("category"),
      initcap(key(col("sous_categorie"))).as("subcategory"),
      money(col("prix_achat_ht")).as("cost"), money(col("prix_vente_ttc")).as("price"),
      date(col("date_maj")).as("updated"))
    val w = Window.partitionBy("sku").orderBy(col("updated").desc_nulls_last, col("label"), col("price"))
    prices.withColumn("price_ttc", when(col("price") > col("cost") * 50, col("price") / 100)
      .otherwise(col("price")).cast(Model.money))
      .withColumn("cost_ht", when(col("cost") > col("price_ttc") * 10, col("cost") / 100)
        .otherwise(col("cost")).cast(Model.money))
      .filter(col("sku").isNotNull && col("price_ttc") > 0 && col("cost_ht") > 0)
      .withColumn("rank", row_number().over(w)).filter(col("rank") === 1)
      .select("sku", "label", "brand", "category", "subcategory", "cost_ht", "price_ttc")
  }

  def stores(raw: DataFrame): DataFrame =
    raw.select(upper(clean(col("code_magasin"))).as("store_id"), clean(col("nom")).as("name"),
      upper(clean(col("code_commune"))).as("commune_code"), postal(col("adresse.code_postal")).as("postal_code"),
      initcap(key(col("adresse.ville"))).as("city"), number(col("surface_m2")).cast("double").as("surface_m2"),
      number(col("coordonnees.lat")).cast("double").as("latitude"),
      number(col("coordonnees.lon")).cast("double").as("longitude"),
      date(col("date_ouverture")).as("opened"), date(col("date_fermeture")).as("closed"))
      .withColumn("latitude", when(col("latitude").between(-90, 90), col("latitude")))
      .withColumn("longitude", when(col("longitude").between(-180, 180), col("longitude")))
      .withColumn("surface_m2", when(col("surface_m2") > 0, col("surface_m2")))
      .filter(col("store_id").isNotNull).dropDuplicates("store_id")

  // Un signal statistique n'est pas une preuve d'erreur : on le garde pour examen, sans effacer la vente.
  def zscore(df: DataFrame, value: String, groups: Seq[String], name: String): DataFrame = {
    val w = if (groups.isEmpty) Window.partitionBy(lit(1)) else Window.partitionBy(groups.map(col): _*)
    df.withColumn(s"${name}_n", count(col(value)).over(w))
      .withColumn(s"${name}_mean", avg(col(value)).over(w))
      .withColumn(s"${name}_sd", stddev_samp(col(value)).over(w))
      .withColumn(s"${name}_z", when(col(s"${name}_n") >= 30 && col(s"${name}_sd") > 0,
        (col(value) - col(s"${name}_mean")) / col(s"${name}_sd")))
      .withColumn(s"${name}_outlier", coalesce(abs(col(s"${name}_z")) > 3, lit(false)))
      .drop(s"${name}_n", s"${name}_mean", s"${name}_sd")
  }
}
