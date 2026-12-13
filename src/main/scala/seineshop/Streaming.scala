package seineshop

import java.nio.file.{Files, Path, StandardOpenOption}
import java.time.Instant
import java.util.{Properties, UUID}
import org.apache.kafka.clients.admin.{AdminClient, NewTopic}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import org.bson.Document
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.types._
import scala.jdk.CollectionConverters._
import scala.util.Random

object Streaming {
  def brokers: String = sys.env.getOrElse("KAFKA_BROKERS", "localhost:9092")
  val clickTopic = "seineshop.clickstream"
  val stockTopic = "seineshop.stock"
  val schema: StructType = Model.strings("event_id", "movement_id", "session_id", "user_id",
    "event_type", "sku", "category", "device", "store_code", "reason", "event_time")
    .add("price", DoubleType).add("qty", IntegerType).add("amount", DoubleType)
    .add("delta", IntegerType).add("stock_after", IntegerType)

  def topics(): Unit = {
    val p = new Properties()
    p.put("bootstrap.servers", brokers)
    val admin = AdminClient.create(p)
    try {
      val existing = admin.listTopics().names().get()
      val needed = Seq(clickTopic, stockTopic).filterNot(existing.contains)
        .map(n => new NewTopic(n, 1, 1.toShort))
      if (needed.nonEmpty) admin.createTopics(needed.asJava).all().get()
    } finally admin.close()
  }

  def generate(o: Main.Options): Unit = {
    topics()
    val p = new Properties()
    p.put("bootstrap.servers", brokers)
    p.put("key.serializer", classOf[StringSerializer].getName)
    p.put("value.serializer", classOf[StringSerializer].getName)
    p.put("acks", "all")
    p.put("enable.idempotence", "true")
    val producer = new KafkaProducer[String, String](p)
    val random = new Random(42)
    val run = UUID.randomUUID().toString
    var stockLevel = 50
    val journal = Path.of(o.out, "anomalies.jsonl")
    Files.createDirectories(journal.getParent)
    def log(kind: String, id: String): Unit = Files.writeString(journal,
      new Document("run", run).append("kind", kind).append("id", id)
        .append("logged_at", Instant.now().toString).toJson + "\n",
      StandardOpenOption.CREATE, StandardOpenOption.APPEND)
    def send(topic: String, id: String, doc: Document): Unit =
      producer.send(new ProducerRecord[String, String](topic, id, doc.toJson)).get()
    try {
      for (second <- 0 until o.seconds) {
        val start = System.nanoTime()
        val phase = second % 60
        val rate = if (phase >= 20 && phase < 25) o.rate * 4
          else if (phase >= 40 && phase < 45) math.max(1, o.rate / 5) else o.rate
        if (phase == 20) log("traffic_spike", s"$run-$second")
        if (phase == 40) log("traffic_drop", s"$run-$second")
        for (i <- 0 until rate) {
          val id = s"$run-$second-$i"
          val event = Seq("view", "add_to_cart", "remove_from_cart", "checkout", "payment")(random.nextInt(5))
          val suspicious = second % 30 == 0 && i == 0
          val late = random.nextInt(50) == 0
          val invalid = random.nextInt(100) == 0 && !suspicious
          val timestamp = Instant.now().minusSeconds(if (late) 240 else 0)
          val doc = new Document("event_id", id).append("session_id", s"$run-session-${second / 10}-${i % 5}")
            .append("user_id", s"user-${i % 20}").append("event_type", if (invalid) "invalid" else if (suspicious) "payment" else event)
            .append("sku", f"${1 + random.nextInt(3200)}%08d").append("category", "Maison")
            .append("price", 19.99).append("qty", 1).append("device", "mobile")
            .append("amount", if (suspicious) 9999.0 else 19.99).append("event_time", timestamp.toString)
          send(clickTopic, id, doc)
          if (suspicious) log("suspicious_payment", id)
          if (late) log("late", id)
          if (invalid) log("invalid", id)
          if (random.nextInt(25) == 0) { send(clickTopic, id, doc); log("duplicate", id) }
          if (i == 0) {
            val stockId = s"stock-$id"
            val low = second % 30 == 0
            val nextStock = if (low) 2 else if (stockLevel <= 5) 50 else stockLevel - 1
            val stock = new Document("movement_id", stockId).append("store_code", "M001")
              .append("sku", "00000001").append("delta", nextStock - stockLevel)
              .append("stock_after", nextStock).append("reason", if (nextStock > stockLevel) "restock" else "sale")
              .append("event_time", timestamp.toString)
            send(stockTopic, stockId, stock)
            stockLevel = nextStock
            if (low) log("low_stock", stockId)
          }
        }
        val remaining = 1000L - (System.nanoTime() - start) / 1000000
        if (remaining > 0) Thread.sleep(remaining)
      }
    } finally producer.close()
    println(s"Génération terminée ; journal : $journal")
  }

  def run(spark: SparkSession, o: Main.Options): Unit = {
    topics()
    val source = spark.readStream.format("kafka").option("kafka.bootstrap.servers", brokers)
      .option("subscribe", s"$clickTopic,$stockTopic").option("startingOffsets", "earliest")
      .option("maxOffsetsPerTrigger", 5000).load()
    val parsed = source.select(col("topic"), col("partition"), col("offset"),
      col("value").cast("string").as("raw"), from_json(col("value").cast("string"), schema).as("event"))
      .select(col("topic"), col("partition"), col("offset"), col("raw"), col("event.*"))
      .withColumn("id", coalesce(col("event_id"), col("movement_id")))
      .withColumn("event_time", try_to_timestamp(col("event_time")))
      .withColumn("valid", coalesce(col("id").isNotNull && col("event_time").isNotNull &&
        col("sku").rlike("^\\d{8}$") && col("event_time") <= current_timestamp() + expr("INTERVAL 5 MINUTES") &&
        when(col("topic") === clickTopic,
          col("session_id").isNotNull && col("event_type").isin("view", "add_to_cart", "remove_from_cart", "checkout", "payment") &&
            (col("event_type") =!= "payment" || col("amount").between(0, 1000000000)))
          .otherwise(col("store_code").isNotNull && col("delta").isNotNull &&
            col("stock_after").isNotNull && col("stock_after") >= 0), lit(false)))
    val valid = parsed.filter(col("valid"))
      .withWatermark("event_time", "2 minutes").dropDuplicatesWithinWatermark("topic", "id")
    val clicks = valid.filter(col("topic") === clickTopic)
    val kpis = clicks.groupBy(window(col("event_time"), "1 minute"), col("sku"))
      .agg(sum(when(col("event_type") === "payment", col("amount").cast(Model.money)).otherwise(lit(0))).as("revenue_ttc"),
        sum(when(col("event_type") === "view", 1L).otherwise(0L)).as("views"),
        sum(when(col("event_type") === "payment", 1L).otherwise(0L)).as("payments"))
      .select(col("window.start").as("minute"), col("sku"), col("revenue_ttc"), col("views"), col("payments"))
      .withColumn("_id", sha2(to_json(struct(col("minute"), col("sku"))), 256))
    val alerts = valid.filter((col("topic") === stockTopic && col("stock_after") <= 5) ||
      (col("topic") === clickTopic && col("event_type") === "payment" && col("amount") > 2000))
      .withColumn("kind", when(col("topic") === stockTopic, "low_stock").otherwise("suspicious_payment"))
      .withColumn("_id", sha2(concat_ws(":", col("topic"), col("id"), col("kind")), 256))
      .select("_id", "id", "kind", "event_time", "store_code", "sku", "amount", "stock_after")
    val rejected = parsed.filter(!col("valid"))
      .withColumn("_id", sha2(concat_ws(":", col("topic"), col("partition"), col("offset")), 256))
      .select("_id", "topic", "partition", "offset", "raw")

    def start(df: DataFrame, name: String, mode: String) = df.writeStream.queryName(name).outputMode(mode)
      .option("checkpointLocation", s"${o.out}/checkpoints/$name").trigger(Trigger.ProcessingTime("5 seconds"))
      .foreachBatch((batch: DataFrame, _: Long) => {
        // isEmpty puis save sont deux actions : matérialiser une fois évite de relire Kafka et l'état.
        batch.persist()
        try { if (!batch.isEmpty) Mongo.write(batch, name) }
        finally batch.unpersist()
      }).start()
    // Deux opérateurs à état se suivent (dédoublonnage puis fenêtre) : sortie append,
    // une fois la minute finalisée par le watermark, plutôt qu'une sortie update non supportée.
    val queries = Seq(start(kpis, "realtime_kpis", "append"), start(alerts, "alerts", "append"),
      start(rejected, "invalid_events", "append"))
    try {
      val until = System.nanoTime() + o.seconds * 1000000000L
      while (System.nanoTime() < until && queries.forall(_.isActive)) Thread.sleep(1000)
      queries.foreach(_.exception.foreach(e => throw e))
    } finally {
      queries.foreach(_.stop())
      val progress = queries.flatMap(q => q.recentProgress.map(p => s"""{"query":"${q.name}","progress":${p.json}}"""))
      Main.text(s"${o.out}/stream_progress.jsonl", progress.mkString("", "\n", "\n"))
    }
    println(s"Streaming arrêté proprement après ${o.seconds} secondes.")
  }
}
