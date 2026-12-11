package seineshop

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.{Files, Path}
import java.io.IOException
import java.time.{Duration, Instant}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object External {
  val holidaysUrl = "https://etalab.github.io/jours-feries-france-data/csv/jours_feries_metropole.csv"
  private val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(15))
    .followRedirects(HttpClient.Redirect.NORMAL).build()

  def download(url: String, path: Path, timeout: Duration = Duration.ofSeconds(40)): Unit = {
    if (!Files.exists(path)) {
      val request = HttpRequest.newBuilder(URI.create(url)).timeout(timeout)
        .header("User-Agent", "SeineShop360-projet-etudiant").build()
      var body: Option[String] = None
      for (attempt <- 1 to 3 if body.isEmpty) {
        try {
          val response = client.send(request, HttpResponse.BodyHandlers.ofString())
          if (response.statusCode() == 200) body = Some(response.body())
          else if (response.statusCode() >= 500 || response.statusCode() == 429)
            throw new IOException(s"HTTP ${response.statusCode()} : $url")
          else throw new IllegalStateException(s"HTTP ${response.statusCode()} : $url")
        } catch {
          case e: IOException =>
            if (attempt == 3) throw new IOException(s"Téléchargement impossible après 3 essais : $url", e)
            println(s"Nouvel essai $attempt/3 pour $url : ${e.getMessage}")
            Thread.sleep(1000L * attempt)
        }
      }
      Files.createDirectories(path.getParent)
      val temporary = path.resolveSibling(path.getFileName.toString + ".part")
      Files.writeString(temporary, body.get)
      Files.move(temporary, path, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
      Main.text(path.toString + ".source.txt", s"$url\nConsulté le ${Instant.now()}\n")
    }
  }

  def load(spark: SparkSession, stores: DataFrame, out: String): (DataFrame, DataFrame) = {
    val root = Path.of(out, "external")
    val holidayPath = root.resolve("holidays.csv")
    download(holidaysUrl, holidayPath)
    val rawHolidays = spark.read.schema(Model.holiday).option("header", "true").csv(holidayPath.toString)
    Quality.report(rawHolidays, out, "holidays", "before")
    val holidays = rawHolidays.select(Cleaning.date(col("date")).as("sale_date"),
      Cleaning.clean(col("nom_jour_ferie")).as("holiday"))
      .filter(col("sale_date").between("2023-01-01", "2025-12-31") && col("holiday").isNotNull)
      .groupBy("sale_date").agg(concat_ws(" / ", sort_array(collect_set(col("holiday")))).as("holiday"))
    Quality.report(holidays, out, "holidays", "after")

    val codes = stores.select("commune_code").distinct().collect().map(_.getString(0)).sorted
    require(codes.nonEmpty && codes.forall(c => c != null && c.matches("[0-9A-B]{5}")), "Code INSEE invalide")
    println(s"Enrichissement géographique : ${codes.length} communes (réponses déjà en cache réutilisées)")
    val paths = codes.map { code =>
      val path = root.resolve(s"communes/$code.json")
      download(s"https://geo.api.gouv.fr/communes/$code?fields=nom,code,population,centre,departement,region", path)
      path.toString
    }
    val raw = spark.read.schema(Model.commune).option("mode", "FAILFAST").json(paths.toIndexedSeq: _*)
    Quality.report(raw, out, "communes", "before")
    val communes = raw.select(col("code").as("commune_code"), Cleaning.clean(col("nom")).as("commune_name"),
      col("population").try_cast("long").as("population"),
      col("departement.code").as("department"), col("region.nom").as("region"),
      col("centre.coordinates").getItem(1).as("centre_latitude"),
      col("centre.coordinates").getItem(0).as("centre_longitude"))
      .filter(col("commune_code").isNotNull).dropDuplicates("commune_code")
      .withColumn("population", when(col("population") > 0, col("population")))
    require(communes.count() == codes.length, "L'API n'a pas renvoyé toutes les communes attendues")
    Quality.report(communes, out, "communes", "after")
    (holidays, communes)
  }
}
