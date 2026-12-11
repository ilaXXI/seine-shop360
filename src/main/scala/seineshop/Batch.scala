package seineshop

import java.nio.file.{Files, Path}
import java.nio.ByteBuffer
import java.nio.charset.{CharacterCodingException, StandardCharsets}
import scala.jdk.CollectionConverters._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object Batch {
  def readSales(spark: SparkSession, o: Main.Options): DataFrame = {
    val base = Path.of(o.data, "ventes_magasins")
    val stream = Files.walk(base)
    val paths = try stream.iterator().asScala
      .filter(p => p.toString.endsWith(".csv") && o.month.forall(m => p.getParent.getFileName.toString == m))
      .toVector finally stream.close()
    require(paths.nonEmpty, "Aucun fichier de ventes pour la période choisie")
    // Séparateur ET encodage changent selon les fichiers. Le décodage UTF-8 est strict.
    val groups = paths.groupBy { p =>
      val bytes = Files.readAllBytes(p)
      val (text, encoding) = try {
        (StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString, "UTF-8")
      } catch {
        case _: CharacterCodingException => (new String(bytes, java.nio.charset.Charset.forName("windows-1252")), "windows-1252")
      }
      (if (text.takeWhile(_ != '\n').contains(";")) ";" else ",", encoding)
    }
    import spark.implicits._
    Main.csv(groups.toSeq.map { case ((sep, encoding), files) => (sep, encoding, files.size) }
      .toDF("separator", "encoding", "files"), s"${o.out}/quality/csv_formats")
    groups.toSeq.sortBy(_._1).map { case ((sep, encoding), files) =>
      spark.read.schema(Model.sale).option("header", "true").option("sep", sep)
        .option("encoding", encoding).option("mode", "PERMISSIVE").csv(files.map(_.toString): _*)
    }.reduce(_.unionByName(_))
  }

  def prepareStores(spark: SparkSession, o: Main.Options): DataFrame = {
    val original = Files.readString(Path.of(o.data, "magasins.json"))
    val marker = """:\s*x{2,}(?=\s*[,}])""".r
    val occurrences = marker.findAllIn(original).length
    val repaired = marker.replaceAllIn(original, ": null")
    Main.text(s"${o.out}/quality/store_syntax.txt",
      s"Marqueurs non JSON remplacés par null : $occurrences\nFichier d'origine non modifié.\n")
    val path = s"${o.out}/external/stores_syntax.json"
    Main.text(path, repaired)
    spark.read.schema(Model.store).option("multiLine", "true").option("mode", "FAILFAST").json(path)
  }

  def storeLines(raw: DataFrame, people: Customers.Result): DataFrame =
    raw.filter(col("_corrupt_record").isNull).select(Cleaning.clean(col("ticket_id")).as("transaction_id"),
      upper(Cleaning.clean(col("code_magasin"))).as("store_id"), lit("store").as("channel"),
      Cleaning.timestamp(col("date_heure"), "Europe/Paris").as("sold_at"), Cleaning.sku(col("sku")).as("sku"),
      col("quantite").try_cast("int").as("quantity"), Cleaning.money(col("prix_unitaire")).as("unit_price"),
      when(Cleaning.clean(col("remise")).isNull, lit(0)).otherwise(Cleaning.number(col("remise"))).as("discount"),
      Cleaning.clean(col("carte_fidelite")).as("loyalty_id"))
      .dropDuplicates()
      .join(people.loyalty.select(col("link").as("loyalty_id"), col("customer_id")), Seq("loyalty_id"), "left")
      .withColumn("postal_code", lit(null).cast("string"))
      .withColumn("sale_id", sha2(to_json(struct(
        col("channel"), col("transaction_id"), col("store_id"), col("sold_at"), col("sku"),
        col("quantity"), col("unit_price"), col("discount"), col("loyalty_id"))), 256)).drop("loyalty_id")

  def webLines(raw: DataFrame, people: Customers.Result): DataFrame = {
    // On dédoublonne les commandes AVANT posexplode : deux lignes identiques d'une même commande restent distinctes.
    val w = Window.partitionBy("order_id").orderBy(sha2(to_json(struct(col("*"))), 256))
    val orders = raw.filter(col("_corrupt_record").isNull && col("order_id").isNotNull)
      .withColumn("r", row_number().over(w)).filter(col("r") === 1).drop("r")
      .filter(lower(col("status")).isin("delivered", "returned"))
      .withColumn("web_id", Cleaning.clean(col("customer.web_user_id")))
      .withColumn("email", Cleaning.email(col("customer.email")))
    Customers.resolveWeb(orders, people.web, people.emails)
      .select(col("*"), posexplode(col("lines")).as(Seq("line_index", "line")))
      .select(Cleaning.clean(col("order_id")).as("transaction_id"), lit(null).cast("string").as("store_id"),
        lower(Cleaning.clean(col("channel"))).as("channel"), col("customer_id"),
        Cleaning.timestamp(coalesce(col("created_at"), col("order_ts")), "UTC").as("sold_at"),
        Cleaning.sku(col("line.sku")).as("sku"),
        when(lower(col("status")) === "returned", -abs(col("line.qty").try_cast("int")))
          .otherwise(col("line.qty").try_cast("int")).as("quantity"),
        Cleaning.money(col("line.unit_price")).as("unit_price"),
        when(Cleaning.clean(col("line.discount_rate")).isNull, lit(0))
          .otherwise(Cleaning.number(col("line.discount_rate"))).as("discount"),
        Cleaning.postal(coalesce(col("shipping.postal_code"), col("delivery.zip"))).as("postal_code"),
        sha2(concat_ws(":", lit("web"), col("order_id"), col("line_index")), 256).as("sale_id"))
  }

  def sales(lines: DataFrame, products: DataFrame, stores: DataFrame, out: String): DataFrame = {
    val joined = lines.join(products, Seq("sku"), "left")
      .join(stores.select("store_id", "opened", "closed"), Seq("store_id"), "left")
      .withColumn("price_corrected", col("unit_price") / col("price_ttc") >= 80 &&
        col("unit_price") / col("price_ttc") <= 120)
      .withColumn("unit_price", when(col("price_corrected"), col("unit_price") / 100)
        .otherwise(col("unit_price")).cast(Model.money))
      .withColumn("sale_date", to_date(from_utc_timestamp(col("sold_at"), "Europe/Paris")))
      .withColumn("reason", concat_ws("|",
        when(col("transaction_id").isNull, "transaction_missing"),
        when(col("sold_at").isNull || !col("sale_date").between("2023-01-01", "2025-12-31"), "invalid_date"),
        when(col("sku").isNull || col("cost_ht").isNull, "unknown_product"),
        when(col("quantity").isNull || col("quantity") === 0 || abs(col("quantity")) > 20, "invalid_quantity"),
        when(col("unit_price").isNull || col("unit_price") <= 0, "invalid_price"),
        when(col("discount").isNull || !col("discount").between(0, 1), "invalid_discount"),
        when(col("channel") === "store" && (col("opened").isNull ||
          col("sale_date") < col("opened") || col("sale_date") > col("closed")), "store_not_open"),
        when(!col("channel").isin("store", "web", "app"), "invalid_channel")))
      .cache()
    Main.csv(joined.filter(length(col("reason")) > 0).select(
      "sale_id", "transaction_id", "channel", "store_id", "sku", "quantity", "unit_price", "reason"),
      s"$out/quality/rejected_sales")
    Main.csv(joined.groupBy("price_corrected").count(), s"$out/quality/price_corrections")
    val valid = joined.filter(length(col("reason")) === 0)
      .withColumn("discount", col("discount").cast("decimal(6,4)"))
      .withColumn("revenue_ttc", (col("quantity") * col("unit_price") * (lit(1) - col("discount"))).cast(Model.money))
      .withColumn("margin_ht", (col("revenue_ttc") / lit(1.20) - col("quantity") * col("cost_ht")).cast(Model.money))
      .withColumn("is_return", col("quantity") < 0)
      .select("sale_id", "transaction_id", "channel", "store_id", "customer_id", "sold_at", "sale_date",
        "sku", "quantity", "unit_price", "discount", "revenue_ttc", "margin_ht", "category",
        "subcategory", "postal_code", "is_return")
    import lines.sparkSession.implicits._
    val canonical = valid.as[Model.Sale].toDF().cache()
    require(canonical.select("sale_id").distinct().count() == canonical.count(),
      "Identifiants de vente non uniques : vérifier le grain des jointures")
    joined.unpersist()
    canonical
  }

  def run(spark: SparkSession, o: Main.Options): Unit = {
    import spark.implicits._
    val suffix = o.month.fold("")(m => s"/sample-$m")
    val out = o.out + suffix
    val cfg = o.copy(out = out)
    println(s"Ingestion ${o.month.getOrElse("2023-2025 complet")} → $out")
    val rawProducts = spark.read.schema(Model.product).option("header", "true").option("sep", ";")
      .option("mode", "PERMISSIVE").csv(s"${o.data}/catalogue_produits.csv").cache()
    val rawCrm = spark.read.schema(Model.crm).option("header", "true")
      .option("mode", "PERMISSIVE").csv(s"${o.data}/clients_crm.csv").cache()
    val rawStores = prepareStores(spark, cfg).cache()
    val rawSales = readSales(spark, cfg).cache()
    // On lit tous les mois web : des événements du 1er janvier UTC se trouvent dans le fichier de décembre.
    val rawWeb = spark.read.schema(Model.web).option("pathGlobFilter", "*.jsonl")
      .json(s"${o.data}/commandes_web").cache()
    Quality.report(rawProducts, out, "products", "before")
    Quality.report(rawCrm, out, "customers", "before")
    Quality.report(rawStores, out, "stores", "before")
    Quality.report(rawSales, out, "store_sales", "before",
      Map("negative_quantity" -> (col("quantite").try_cast("int") < 0)))
    Quality.report(rawWeb, out, "web_orders", "before",
      Map("invalid_json" -> col("_corrupt_record").isNotNull, "cancelled" -> (col("status") === "cancelled")))
    Seq("products" -> rawProducts, "customers" -> rawCrm, "store_sales" -> rawSales, "web_orders" -> rawWeb)
      .foreach { case (name, raw) =>
        Main.csv(raw.filter(col("_corrupt_record").isNotNull).select("_corrupt_record"),
          s"$out/quality/malformed/$name")
      }

    val products = Cleaning.products(rawProducts).as[Model.Product].toDF().cache()
    val baseStores = Cleaning.stores(rawStores).as[Model.Store].toDF().cache()
    val (holidays, communes) = External.load(spark, baseStores, out)
    val stores = baseStores.join(communes, Seq("commune_code"), "left")
      .withColumn("location_source", when(col("latitude").isNotNull && col("longitude").isNotNull, "provided")
        .otherwise("commune_centre"))
      .withColumn("latitude", when(col("location_source") === "provided", col("latitude"))
        .otherwise(col("centre_latitude")))
      .withColumn("longitude", when(col("location_source") === "provided", col("longitude"))
        .otherwise(col("centre_longitude")))
      .drop("centre_latitude", "centre_longitude").cache()
    val people = Customers.build(spark, rawCrm, rawWeb, out)
    val storeSales = storeLines(rawSales, people)
    val onlineSales = webLines(rawWeb, people)
    val allLines = storeSales.unionByName(onlineSales)
    val selected = o.month.fold(allLines) { m =>
      allLines.filter(date_format(from_utc_timestamp(col("sold_at"), "Europe/Paris"), "yyyy-MM") === m)
    }
    val fact = sales(selected, products, stores, out)
    Quality.report(products, out, "products", "after")
    Quality.report(people.customers, out, "customers", "after")
    Quality.report(stores, out, "stores", "after")
    Quality.report(fact.filter(col("channel") === "store"), out, "store_sales", "after")
    Quality.report(fact.filter(col("channel") =!= "store"), out, "web_orders", "after")
    val flagged = Cleaning.zscore(Cleaning.zscore(fact, "unit_price", Seq("sku"), "price"),
      "revenue_ttc", Seq("subcategory"), "amount")
    Main.csv(flagged.filter(col("price_outlier") || col("amount_outlier")).select(
      "sale_id", "sku", "subcategory", "unit_price", "revenue_ttc", "price_z", "amount_z",
      "price_outlier", "amount_outlier"), s"$out/quality/statistics/sales")

    fact.createOrReplaceTempView("fact_sales")
    stores.createOrReplaceTempView("stores")
    holidays.createOrReplaceTempView("holidays")
    val postalRegions = stores.select("postal_code", "region", "department")
      .groupBy("postal_code").agg(countDistinct("region").as("regions"), countDistinct("department").as("departments"),
        first("region").as("postal_region"), first("department").as("postal_department"))
      .withColumn("postal_region", when(col("regions") === 1, col("postal_region")))
      .withColumn("postal_department", when(col("departments") === 1, col("postal_department")))
      .drop("regions", "departments")
    val enriched = fact.join(stores.select("store_id", "region", "department", "surface_m2", "population"),
      Seq("store_id"), "left").join(postalRegions, Seq("postal_code"), "left")
      .withColumn("region", coalesce(col("region"), col("postal_region")))
      .withColumn("department", coalesce(col("department"), col("postal_department")))
      .drop("postal_region", "postal_department").join(holidays, Seq("sale_date"), "left")
    enriched.createOrReplaceTempView("sales")
    val daily = spark.sql("""
      SELECT store_id, sale_date, category, channel, region, department, holiday,
        SUM(revenue_ttc) AS revenue_ttc, SUM(margin_ht) AS margin_ht,
        SUM(quantity) AS units, COUNT(DISTINCT transaction_id) AS transactions
      FROM sales GROUP BY store_id, sale_date, category, channel, region, department, holiday
    """)
    val rfm = spark.sql("""
      SELECT customer_id, DATEDIFF(DATE '2026-01-01', MAX(CASE WHEN NOT is_return THEN sale_date END)) AS recency,
        COUNT(DISTINCT CASE WHEN NOT is_return THEN CONCAT(channel, ':', transaction_id) END) AS frequency,
        SUM(revenue_ttc) AS monetary, MIN(CASE WHEN NOT is_return THEN sale_date END) AS first_purchase,
        MAX(CASE WHEN NOT is_return THEN sale_date END) AS last_purchase
      FROM fact_sales WHERE customer_id IS NOT NULL GROUP BY customer_id
    """)
    val customers = people.customers.join(rfm, Seq("customer_id"), "left")
      .withColumn("segment", when(col("frequency").isNull, "sans_achat")
        .when(col("recency") > 180, "inactif").when(col("frequency") >= 5, "fidele").otherwise("occasionnel"))
    Seq("products" -> products, "stores" -> stores, "customers" -> customers,
      "fact_sales" -> fact, "sales_daily" -> daily).foreach { case (name, df) =>
      df.write.mode("overwrite").parquet(s"$out/tables/$name")
    }
    analyse(spark, out)
    val totals = fact.agg(count(lit(1)), sum("revenue_ttc"), sum("margin_ht")).first()
    Main.text(s"$out/resume.txt",
      s"""Seine & Shop 360 — ${o.month.getOrElse("2023-2025")}
         |Lignes de vente retenues : ${totals.get(0)}
         |CA net des retours, TTC, hors livraison : ${totals.get(1)} EUR
         |Marge estimée HT (TVA conventionnelle 20 %) : ${totals.get(2)} EUR
         |Clients consolidés : ${customers.count()}
         |Magasins : ${stores.count()}
         |Les rapports détaillés sont dans quality/ et analyses/.
         |Une valeur z > 3 signale une observation à examiner, pas une suppression automatique.
         |""".stripMargin)
    println(Files.readString(Path.of(out, "resume.txt")))
    spark.catalog.clearCache()
  }

  def analyse(spark: SparkSession, out: String): Unit = {
    val queries = Seq(
      "monthly" -> """
        WITH monthly AS (
          SELECT channel, DATE_FORMAT(sale_date, 'yyyy-MM') AS month, SUM(revenue_ttc) AS revenue_ttc,
            SUM(margin_ht) AS margin_ht, COUNT(DISTINCT transaction_id) AS transactions,
            SUM(quantity) AS units
          FROM fact_sales GROUP BY channel, DATE_FORMAT(sale_date, 'yyyy-MM'))
        SELECT a.*, a.revenue_ttc / NULLIF(a.transactions, 0) AS average_basket,
          a.units / NULLIF(a.transactions, 0) AS units_per_basket,
          100 * (a.revenue_ttc / NULLIF(b.revenue_ttc, 0) - 1) AS growth_yoy_percent
        FROM monthly a LEFT JOIN monthly b
          ON a.channel = b.channel AND a.month = DATE_FORMAT(ADD_MONTHS(TO_DATE(CONCAT(b.month, '-01')), 12), 'yyyy-MM')
        ORDER BY a.month, a.channel
      """,
      "category_region" -> """
        SELECT channel, COALESCE(region, 'web_non_rattache') AS region, category,
          YEAR(sale_date) AS year, SUM(revenue_ttc) AS revenue_ttc, SUM(margin_ht) AS margin_ht,
          SUM(revenue_ttc) / COUNT(DISTINCT transaction_id) AS average_basket
        FROM sales GROUP BY channel, region, category, YEAR(sale_date)
        ORDER BY year, channel, region, category
      """,
      "seasonality" -> """
        SELECT channel, MONTH(sale_date) AS month, DAYOFWEEK(sale_date) AS weekday,
          holiday IS NOT NULL AS is_holiday, COUNT(DISTINCT sale_date) AS observed_days,
          SUM(revenue_ttc) AS revenue_ttc,
          SUM(revenue_ttc) / COUNT(DISTINCT sale_date) AS revenue_per_observed_day
        FROM sales GROUP BY channel, MONTH(sale_date), DAYOFWEEK(sale_date), holiday IS NOT NULL
        ORDER BY channel, month, weekday, is_holiday
      """,
      "stores" -> """
        SELECT store_id, region, MAX(surface_m2) AS surface_m2, MAX(population) AS population,
          SUM(revenue_ttc) AS revenue_ttc, SUM(margin_ht) AS margin_ht,
          SUM(revenue_ttc) / NULLIF(MAX(surface_m2), 0) AS revenue_per_m2,
          SUM(revenue_ttc) / NULLIF(MAX(population), 0) AS revenue_per_inhabitant,
          COUNT(DISTINCT sale_date) AS observed_days
        FROM sales WHERE channel = 'store' GROUP BY store_id, region ORDER BY revenue_per_m2
      """,
      "web_share" -> """
        WITH geography AS (
          SELECT f.*, COALESCE(f.postal_code, s.postal_code) AS geo_postal
          FROM fact_sales f LEFT JOIN stores s ON f.store_id = s.store_id)
        SELECT SUBSTRING(geo_postal, 1, 2) AS postal_area, SUM(revenue_ttc) AS revenue_ttc,
          SUM(CASE WHEN channel IN ('web', 'app') THEN revenue_ttc ELSE 0 END) /
            NULLIF(SUM(revenue_ttc), 0) AS web_share
        FROM geography GROUP BY SUBSTRING(geo_postal, 1, 2) ORDER BY postal_area
      """,
      "loyalty" -> """
        WITH purchases AS (
          SELECT customer_id, channel, transaction_id, MIN(sale_date) AS purchase_date
          FROM fact_sales WHERE customer_id IS NOT NULL AND NOT is_return
          GROUP BY customer_id, channel, transaction_id),
        gaps AS (
          SELECT *, DATEDIFF(purchase_date,
            LAG(purchase_date) OVER (PARTITION BY customer_id ORDER BY purchase_date, channel, transaction_id)) AS gap
          FROM purchases),
        per_customer AS (
          SELECT customer_id, COUNT(*) AS purchases, AVG(gap) AS average_gap FROM gaps GROUP BY customer_id)
        SELECT COUNT(*) AS buyers, SUM(CASE WHEN purchases > 1 THEN 1 ELSE 0 END) / COUNT(*) AS repeat_rate,
          AVG(average_gap) AS average_days_between_purchases FROM per_customer
      """)
    queries.foreach { case (name, sql) =>
      Main.text(s"$out/analyses/$name.sql", sql.stripIndent().trim + "\n")
      Main.csv(spark.sql(sql), s"$out/analyses/$name")
    }
    val plan = spark.sql("SELECT category, SUM(revenue_ttc) FROM fact_sales GROUP BY category")
    Main.text(s"$out/analyses/execution_plan.txt", plan.queryExecution.toString)
  }
}
