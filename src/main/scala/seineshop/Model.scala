package seineshop

import java.sql.{Date, Timestamp}
import org.apache.spark.sql.types._

// Les données brutes restent des chaînes : une mauvaise valeur doit être profilée, pas perdue au chargement.
object Model {
  def strings(names: String*): StructType =
    StructType(names.map(StructField(_, StringType, nullable = true)))

  val product = strings("sku", "libelle", "marque", "categorie", "sous_categorie",
    "prix_achat_ht", "prix_vente_ttc", "date_creation", "date_maj", "actif", "_corrupt_record")
  val crm = strings("id_client", "civilite", "nom", "prenom", "email", "telephone",
    "date_naissance", "adresse", "code_postal", "ville", "carte_fidelite",
    "optin_email", "date_inscription", "id_web", "_corrupt_record")
  val sale = strings("ticket_id", "code_magasin", "date_heure", "sku", "quantite",
    "prix_unitaire", "remise", "carte_fidelite", "mode_paiement", "_corrupt_record")
  val store = strings("code_magasin", "nom", "code_commune", "surface_m2", "format",
    "date_ouverture", "date_fermeture")
    .add("adresse", strings("rue", "code_postal", "ville"))
    .add("coordonnees", strings("lat", "lon"))
  val web = strings("order_id", "created_at", "order_ts", "channel", "shipping_fee", "payment",
    "status", "promo_code", "_corrupt_record")
    .add("customer", strings("web_user_id", "email", "first_name", "last_name"))
    .add("shipping", strings("street", "postal_code", "city"))
    .add("delivery", strings("street", "zip", "city"))
    .add("lines", ArrayType(strings("sku", "category", "qty", "unit_price", "discount_rate")))
  val holiday = strings("date", "annee", "zone", "nom_jour_ferie")
  val commune = strings("code", "nom", "population")
    .add("centre", new StructType().add("type", StringType).add("coordinates", ArrayType(DoubleType)))
    .add("departement", strings("code", "nom")).add("region", strings("code", "nom"))
  val money: DecimalType = DecimalType(18, 2)

  case class Product(sku: String, label: String, brand: String, category: String,
                     subcategory: String, cost_ht: BigDecimal, price_ttc: BigDecimal)
  case class Customer(customer_id: String, first_name: Option[String], last_name: Option[String],
                      email: Option[String], phone: Option[String], birth_date: Option[Date],
                      postal_code: Option[String], city: Option[String], consent: Boolean)
  case class Store(store_id: String, name: String, commune_code: String, postal_code: String,
                   city: String, surface_m2: Option[Double], latitude: Option[Double],
                   longitude: Option[Double], opened: Option[Date], closed: Option[Date])
  case class Sale(sale_id: String, transaction_id: String, channel: String, store_id: Option[String],
                  customer_id: Option[String], sold_at: Timestamp, sale_date: Date, sku: String,
                  quantity: Int, unit_price: BigDecimal, discount: BigDecimal,
                  revenue_ttc: BigDecimal, margin_ht: BigDecimal, category: String,
                  subcategory: String, postal_code: Option[String], is_return: Boolean)
}
