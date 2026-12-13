package seineshop

import com.mongodb.client.{MongoClients, MongoDatabase}
import com.mongodb.client.model.{CreateCollectionOptions, ValidationOptions}
import java.nio.file.{Files, Path}
import org.bson.Document
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import scala.jdk.CollectionConverters._

object Mongo {
  def uri: String = sys.env.getOrElse("MONGO_URI", "mongodb://localhost:27017")
  val database = "seineshop"

  def write(df: DataFrame, collection: String): Unit =
    df.write.format("mongodb").mode("append")
      .option("connection.uri", uri).option("database", database).option("collection", collection)
      .option("operationType", "replace").option("upsertDocument", "true").option("idFieldList", "_id")
      .save()

  def validate(db: MongoDatabase): Unit = {
    val schema = Document.parse("""{
      "$jsonSchema": {
        "bsonType": "object", "required": ["_id", "sale_date", "channel", "revenue_ttc", "categories"],
        "properties": {
          "_id": {"bsonType": "string"},
          "sale_date": {"bsonType": "date"},
          "channel": {"enum": ["store", "web", "app"]},
          "revenue_ttc": {"bsonType": "decimal"},
          "categories": {"bsonType": "array", "maxItems": 100}
        }
      }
    }""")
    if (!db.listCollectionNames().into(new java.util.ArrayList[String]()).contains("sales_daily"))
      db.createCollection("sales_daily", new CreateCollectionOptions().validationOptions(
        new ValidationOptions().validator(schema)))
    else db.runCommand(new Document("collMod", "sales_daily").append("validator", schema))
  }

  def run(spark: SparkSession, o: Main.Options): Unit = {
    val out = o.out + o.month.fold("")(m => s"/sample-$m")
    require(Files.exists(Path.of(out, "tables/fact_sales")), "Lancer batch avec la même période avant mongo")
    def table(name: String): DataFrame = spark.read.parquet(s"$out/tables/$name")
    val client = MongoClients.create(uri)
    try {
      val db = client.getDatabase(database)
      validate(db)
      write(table("products").withColumn("_id", col("sku")), "products")
      write(table("customers").withColumn("_id", col("customer_id")), "customers")
      val stores = table("stores").withColumn("_id", col("store_id"))
        .withColumn("location", when(col("longitude").isNotNull && col("latitude").isNotNull,
          struct(lit("Point").as("type"), array(col("longitude"), col("latitude")).as("coordinates"))))
      write(stores, "stores")
      val buckets = table("sales_daily").groupBy("store_id", "sale_date", "channel", "region", "department")
        .agg(first("holiday").as("holiday"),
          sum("revenue_ttc").as("revenue_ttc"), sum("margin_ht").as("margin_ht"),
          collect_list(struct(col("category"), col("revenue_ttc"), col("margin_ht"),
            col("units"), col("transactions"))).as("categories"))
        .withColumn("_id", sha2(to_json(struct(col("store_id"), col("sale_date"), col("channel"),
          col("region"), col("department"))), 256))
        .withColumn("sale_date", col("sale_date").cast("timestamp"))
      write(buckets, "sales_daily")
      db.getCollection("stores").createIndex(Document.parse("""{"location": "2dsphere"}"""))
      db.getCollection("sales_daily").createIndex(Document.parse("""{"store_id": 1, "sale_date": 1}"""))
      db.getCollection("sales_daily").createIndex(Document.parse("""{"region": 1, "sale_date": 1}"""))
      db.getCollection("customers").createIndex(Document.parse("""{"segment": 1, "recency": -1}"""))

      val queries = Seq(
        "top_stores" -> ("sales_daily", """[
          {"$match": {"channel": "store"}}, {"$group": {"_id": "$store_id", "ca": {"$sum": "$revenue_ttc"}}},
          {"$sort": {"ca": -1}}, {"$limit": 10}]"""),
        "categories" -> ("sales_daily", """[
          {"$unwind": "$categories"},
          {"$group": {"_id": "$categories.category", "ca": {"$sum": "$categories.revenue_ttc"}}},
          {"$sort": {"ca": -1}}]"""),
        "segments" -> ("customers", """[
          {"$group": {"_id": "$segment", "clients": {"$sum": 1}, "ca": {"$sum": "$monetary"}}},
          {"$sort": {"clients": -1}}]"""),
        "store_history" -> ("sales_daily", """[
          {"$match": {"store_id": "M001", "sale_date": {"$gte": {"$date": "2023-01-01T00:00:00Z"}}}},
          {"$sort": {"sale_date": 1}}, {"$limit": 31}]"""),
        "near_paris" -> ("stores", """[
          {"$geoNear": {"near": {"type": "Point", "coordinates": [2.35, 48.86]},
            "distanceField": "distance_m", "maxDistance": 20000, "spherical": true}},
          {"$project": {"name": 1, "distance_m": 1, "location_source": 1}}, {"$limit": 10}]"""))
      queries.foreach { case (name, (collection, json)) =>
        val pipeline = Document.parse(s"""{"pipeline": $json}""").getList("pipeline", classOf[Document])
        val results = db.getCollection(collection).aggregate(pipeline).into(new java.util.ArrayList[Document]())
        Main.text(s"$out/mongo/$name.jsonl", results.asScala.map(_.toJson).mkString("", "\n", "\n"))
        Main.text(s"$out/mongo/$name.pipeline.json", json)
      }
      // On conserve le plan choisi réellement, même s'il préfère un COLLSCAN sur une petite collection.
      Seq(
        "store_history" -> Document.parse("""{"find":"sales_daily","filter":{"store_id":"M001"},"sort":{"sale_date":1}}"""),
        "region" -> Document.parse("""{"find":"sales_daily","filter":{"region":"Île-de-France"},"sort":{"sale_date":1}}"""),
        "segments" -> Document.parse("""{"find":"customers","filter":{"segment":"fidele"},"sort":{"recency":-1}}""")
      ).foreach { case (name, command) =>
        val explain = db.runCommand(new Document("explain", command).append("verbosity", "executionStats"))
        Main.text(s"$out/mongo/explain_$name.json", explain.toJson)
      }
      val countBefore = db.getCollection("sales_daily").countDocuments()
      write(buckets, "sales_daily")
      val countAfter = db.getCollection("sales_daily").countDocuments()
      require(countBefore == countAfter, "Échec de l'idempotence MongoDB")
      Main.text(s"$out/mongo/idempotence.txt", s"Avant : $countBefore\nAprès réécriture : $countAfter\n")
      compare(spark, out, buckets.schema)
      println(s"MongoDB alimenté. Requêtes et plans dans $out/mongo/")
    } finally client.close()
  }

  def compare(spark: SparkSession, out: String, schema: org.apache.spark.sql.types.StructType): Unit = {
    // Réutiliser le schéma d'écriture, y compris les décimaux imbriqués : un échantillon
    // MongoDB peut inférer une précision insuffisante pour certains montants.
    def read = spark.read.schema(schema).format("mongodb").option("connection.uri", uri)
      .option("database", database).option("collection", "sales_daily")
    val pipeline = """[{"$match":{"store_id":"M001"}}]"""
    val startPushed = System.nanoTime()
    val pushed = read.option("aggregation.pipeline", pipeline).load().cache()
    val nPushed = pushed.count()
    val elapsedPushed = (System.nanoTime() - startPushed) / 1000000
    val startLocal = System.nanoTime()
    // cache + count matérialisent la collection entière : le filtre suivant ne peut plus être délégué.
    val full = read.load().cache()
    full.count()
    val local = full.filter(col("store_id") === "M001")
    val nLocal = local.count()
    val elapsedLocal = (System.nanoTime() - startLocal) / 1000000
    val pushedAmounts = pushed.select("_id", "revenue_ttc", "margin_ht")
    val localAmounts = local.select("_id", "revenue_ttc", "margin_ht")
    require(nPushed == nLocal && pushedAmounts.exceptAll(localAmounts).isEmpty,
      "Les deux lectures MongoDB ne donnent pas les mêmes identifiants et montants")
    Main.text(s"$out/mongo/pushdown.txt",
      s"Pipeline MongoDB : $nPushed documents, $elapsedPushed ms\n" +
        s"Lecture complète puis filtre Spark : $nLocal documents, $elapsedLocal ms\n" +
        "Un seul passage, caches non contrôlés : comparaison fonctionnelle, pas un benchmark.\n" +
        s"\nPlan délégué\n${pushed.queryExecution}\nPlan local\n${local.queryExecution}\n")
    pushed.unpersist()
    full.unpersist()
  }
}
