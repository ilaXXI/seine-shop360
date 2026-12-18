package seineshop

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.junit.jupiter.api._
import org.junit.jupiter.api.Assertions._

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CleaningTest {
  private var spark: SparkSession = _

  @BeforeAll def open(): Unit = { spark = Main.session() }
  @AfterAll def close(): Unit = { if (spark != null) spark.stop() }

  @Test def missingValues(): Unit = {
    val s = spark
    import s.implicits._
    val result = Seq(" N/A ", "-", "inconnu", "", " Paris ").toDF("v")
      .select(Cleaning.clean(col("v"))).collect()
    assertTrue(result.take(4).forall(_.isNullAt(0)))
    assertEquals("Paris", result(4).getString(0))
  }

  @Test def skuAndPostal(): Unit = {
    val s = spark
    import s.implicits._
    val rows = Seq(("SKU-000012", "1000"), ("12", "01000"), ("unknown", "abc")).toDF("sku", "zip")
      .select(Cleaning.sku(col("sku")), Cleaning.postal(col("zip"))).collect()
    assertEquals("00000012", rows(0).getString(0))
    assertEquals(rows(0), rows(1))
    assertTrue(rows(2).isNullAt(0))
    assertTrue(rows(2).isNullAt(1))
  }

  @Test def amountsUseDecimal(): Unit = {
    val s = spark
    import s.implicits._
    val rows = Seq("12,50 €", "12.50", "abc", " 1 200,99 ").toDF("v")
      .select(Cleaning.money(col("v"))).collect()
    assertEquals(new java.math.BigDecimal("12.50"), rows(0).getDecimal(0))
    assertEquals(rows(0), rows(1))
    assertTrue(rows(2).isNullAt(0))
    assertEquals(new java.math.BigDecimal("1200.99"), rows(3).getDecimal(0))
  }

  @Test def timestampsHandleZonesAndInvalidValues(): Unit = {
    val s = spark
    import s.implicits._
    val rows = Seq("01/07/2023 12:00", "2023-07-01T10:00:00Z", "1688205600000", "0", "31/02/2023 12:00")
      .toDF("v").select(Cleaning.timestamp(col("v"), "Europe/Paris")).collect()
    assertEquals(rows(0), rows(1))
    assertEquals(rows(1), rows(2))
    assertTrue(rows(3).isNullAt(0))
    assertTrue(rows(4).isNullAt(0))
  }

  @Test def winterTimeIsNotSummerTime(): Unit = {
    val s = spark
    import s.implicits._
    val value = Seq("2023-01-03 12:00:00").toDF("v")
      .select(Cleaning.timestamp(col("v"), "Europe/Paris")).first().getTimestamp(0)
    assertEquals("2023-01-03T11:00:00Z", value.toInstant.toString)
  }

  @Test def contactNormalization(): Unit = {
    val s = spark
    import s.implicits._
    val result = Seq((" Jean.Dupont@EXAMPLE.FR ", "06.12.34.56.78", " ÉVRy ")).toDF("e", "p", "n")
      .select(Cleaning.email(col("e")), Cleaning.phone(col("p")), Cleaning.key(col("n"))).first()
    assertEquals("jean.dupont@example.fr", result.getString(0))
    assertEquals("+33612345678", result.getString(1))
    assertEquals("evry", result.getString(2))
  }

  @Test def ambiguousLinksAreNotUsed(): Unit = {
    val s = spark
    import s.implicits._
    val links = Seq(("123", "a"), ("123", "b"), ("456", "c"), ("456", "c"))
      .toDF("loyalty", "customer_id")
    val result = Customers.uniqueLink(links, "loyalty").collect()
    assertEquals(1, result.length)
    assertEquals("456", result(0).getAs[String]("link"))
  }

  @Test def webDuplicateOrdersPreserveLinePositions(): Unit = {
    val s = spark
    import s.implicits._
    val json = """{"order_id":"WEB-1","created_at":"2023-01-01T12:00:00Z","channel":"WEB",
      "customer":{"web_user_id":"W1","email":"a@example.fr"},
      "lines":[{"sku":"1","qty":"1","unit_price":"10","discount_rate":"0"},
               {"sku":"1","qty":"1","unit_price":"10","discount_rate":"0"}],"status":"delivered"}"""
    val raw = spark.read.schema(Model.web).json(Seq(json, json).toDS())
    val empty = Seq.empty[(String, String)].toDF("link", "customer_id")
    val people = Customers.Result(spark.emptyDataFrame, empty, empty, empty)
    val result = Batch.webLines(raw, people).collect()
    assertEquals(2, result.length)
    assertNotEquals(result(0).getAs[String]("sale_id"), result(1).getAs[String]("sale_id"))
  }

  @Test def cancelledOrdersDoNotBecomeSales(): Unit = {
    val s = spark
    import s.implicits._
    val raw = spark.read.schema(Model.web).json(Seq(
      """{"order_id":"X","status":"cancelled","lines":[{"sku":"1","qty":1,"unit_price":10}]}""").toDS())
    val empty = Seq.empty[(String, String)].toDF("link", "customer_id")
    assertEquals(0L, Batch.webLines(raw, Customers.Result(spark.emptyDataFrame, empty, empty, empty)).count())
  }

  @Test def schemaChangeAndWebReturnsAreSupported(): Unit = {
    val s = spark
    import s.implicits._
    val raw = spark.read.schema(Model.web).json(Seq(
      """{"order_id":"WEB-2","order_ts":"2024-07-01T10:00:00Z","channel":"APP",
        "delivery":{"zip":"1000","city":"Bourg-en-Bresse"},"status":"returned",
        "lines":[{"sku":"SKU-1","qty":2,"unit_price":12,"discount_rate":0.1}]}""").toDS())
    val empty = Seq.empty[(String, String)].toDF("link", "customer_id")
    val row = Batch.webLines(raw, Customers.Result(spark.emptyDataFrame, empty, empty, empty)).first()
    assertEquals("app", row.getAs[String]("channel"))
    assertEquals("01000", row.getAs[String]("postal_code"))
    assertEquals(-2, row.getAs[Int]("quantity"))
    assertEquals("2024-07-01T10:00:00Z", row.getAs[java.sql.Timestamp]("sold_at").toInstant.toString)
  }

  @Test def constantSeriesHaveNoZscore(): Unit = {
    val s = spark
    import s.implicits._
    val df = Seq.fill(40)(10.0).toDF("value")
    val result = Cleaning.zscore(df, "value", Seq.empty, "value")
    assertEquals(0L, result.filter(col("value_outlier")).count())
    assertEquals(40L, result.filter(col("value_z").isNull).count())
  }

  @Test def catalogueCategoriesAreReallyUnified(): Unit = {
    val s = spark
    import s.implicits._
    val lines = Seq("sku;libelle;marque;categorie;sous_categorie;prix_achat_ht;prix_vente_ttc;date_creation;date_maj;actif",
      "1;A;B;Sports;Course;5;12;2020-01-01;2025-01-01;1",
      "2;A;B;Hightech;Audio;5;12;2020-01-01;2025-01-01;1",
      "3;A;B;Mode;Haut;5;12;2020-01-01;2025-01-01;1")
    val raw = spark.read.schema(Model.product).option("header", "true").option("sep", ";").csv(lines.toDS())
    val categories = Cleaning.products(raw).select("sku", "category").orderBy("sku").collect()
    assertEquals(Seq("Sport", "High-tech", "Textile"), categories.map(_.getString(1)).toSeq)
  }

  @Test def storeFilesCanMixSeparatorsAndEncodings(): Unit = {
    val root = java.nio.file.Path.of("target/test-inputs")
    val dir = root.resolve("ventes_magasins/2023-01")
    java.nio.file.Files.createDirectories(dir)
    val header = "ticket_id,code_magasin,date_heure,sku,quantite,prix_unitaire,remise,carte_fidelite,mode_paiement"
    java.nio.file.Files.writeString(dir.resolve("utf8.csv"),
      header + "\nT1,M001,2023-01-03 12:00:00,1,1,12,0,-,Espèces\n")
    java.nio.file.Files.writeString(dir.resolve("windows.csv"),
      header.replace(',', ';') + "\nT2;M001;2023-01-03 12:00:00;1;1;12,50;0;-;Espèces\n",
      java.nio.charset.Charset.forName("windows-1252"))
    val result = Batch.readSales(spark, Main.Options("batch", data = root.toString,
      out = "target/test-results/formats")).cache()
    try {
      assertEquals(2L, result.count())
      assertEquals(2L, result.filter(col("mode_paiement") === "Espèces").count())
      assertEquals(0L, result.filter(col("_corrupt_record").isNotNull).count())
    } finally result.unpersist()
  }

  @Test def returnsAndMarginHaveConsistentSigns(): Unit = {
    val s = spark
    import s.implicits._
    val products = Seq(Model.Product("00000001", "A", "B", "Maison", "Cuisine",
      BigDecimal(5), BigDecimal(12))).toDS().toDF()
    val stores = Seq(("M001", java.sql.Date.valueOf("2000-01-01"), Option.empty[java.sql.Date]))
      .toDF("store_id", "opened", "closed")
    val sold = java.sql.Timestamp.from(java.time.Instant.parse("2023-01-03T11:00:00Z"))
    val lines = Seq(
      ("sale", "ticket1", "store", "M001", "client", sold, "00000001", 1, BigDecimal(12), Some(BigDecimal(0)), "75001"),
      ("return", "ticket2", "store", "M001", "client", sold, "00000001", -1, BigDecimal(12), Some(BigDecimal(0)), "75001"),
      ("bad", "ticket3", "store", "M001", "client", sold, "00000001", 1, BigDecimal(12), None, "75001"))
      .toDF("sale_id", "transaction_id", "channel", "store_id", "customer_id", "sold_at", "sku",
        "quantity", "unit_price", "discount", "postal_code")
    val result = Batch.sales(lines, products, stores, "target/test-results/sales")
    try {
      assertEquals(2L, result.count())
      val sale = result.filter(col("sale_id") === "sale").first()
      val returned = result.filter(col("sale_id") === "return").first()
      assertEquals(new java.math.BigDecimal("12.00"), sale.getAs[java.math.BigDecimal]("revenue_ttc"))
      assertEquals(new java.math.BigDecimal("5.00"), sale.getAs[java.math.BigDecimal]("margin_ht"))
      assertEquals(new java.math.BigDecimal("-12.00"), returned.getAs[java.math.BigDecimal]("revenue_ttc"))
      assertEquals(new java.math.BigDecimal("-5.00"), returned.getAs[java.math.BigDecimal]("margin_ht"))
    } finally result.unpersist()
  }

  @Test def outlierIsFlaggedButNotDeleted(): Unit = {
    val s = spark
    import s.implicits._
    val df = (Seq.fill(100)(10.0) :+ 1000.0).toDF("value")
    val result = Cleaning.zscore(df, "value", Seq.empty, "value")
    assertEquals(101L, result.count())
    assertEquals(1L, result.filter(col("value_outlier")).count())
  }

  @Test def optionsRejectUnknownAndIncompleteArguments(): Unit = {
    assertThrows(classOf[IllegalArgumentException], () => Main.options(Array("batch", "--oops", "x")))
    assertThrows(classOf[IllegalArgumentException], () => Main.options(Array("batch", "--month")))
    assertThrows(classOf[IllegalArgumentException], () => Main.options(Array("generate", "--rate", "0")))
  }
}
