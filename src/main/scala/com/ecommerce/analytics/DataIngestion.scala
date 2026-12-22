package com.ecommerce.analytics

import org.apache.spark.sql.{SparkSession, Dataset}
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
import com.ecommerce.models.{Transaction, User, Product, Merchant}

class DataIngestion(spark: SparkSession) {

  import spark.implicits._

  // ---------------------------------------------------------------------
  // QUESTION 2.1 - LECTURE MULTI-FORMAT
  // ---------------------------------------------------------------------

  /** transactions.csv : schema explicite, comme exige par l'enonce. */
  def readTransactions(path: String): Dataset[Transaction] = {
    val schema = StructType(Seq(
      StructField("transaction_id", StringType, nullable = false),
      StructField("user_id", StringType, nullable = false),
      StructField("product_id", StringType, nullable = false),
      StructField("merchant_id", StringType, nullable = false),
      StructField("amount", DoubleType, nullable = false),
      StructField("timestamp", StringType, nullable = false),
      StructField("location", StringType, nullable = true),
      StructField("payment_method", StringType, nullable = true),
      StructField("category", StringType, nullable = true)
    ))

    spark.read
      .option("header", "true")
      .schema(schema)
      .csv(path)
      .as[Transaction]
  }

  /** users.json : un objet JSON par ligne ; preferred_categories est un tableau (champ "imbrique"). */
  def readUsers(path: String): Dataset[User] = {
    val schema = StructType(Seq(
      StructField("user_id", StringType, nullable = false),
      StructField("age", IntegerType, nullable = false),
      StructField("annual_income", DoubleType, nullable = false),
      StructField("city", StringType, nullable = true),
      StructField("customer_segment", StringType, nullable = true),
      StructField("preferred_categories", ArrayType(StringType), nullable = true),
      StructField("registration_date", StringType, nullable = true)
    ))

    spark.read
      .schema(schema)
      .json(path)
      .as[User]
  }

  /** products.parquet : format optimise, le schema est deja embarque dans le fichier. */
  def readProducts(path: String): Dataset[Product] = {
    // Fichiers part-*.parquet enumeres via java.io.File (et non le listStatus de Hadoop) :
    // sous Windows sans winutils.exe/hadoop.dll, RawLocalFileSystem.listStatus sur un
    // dossier declenche un UnsatisfiedLinkError (NativeIO$Windows.access0). Passer les
    // chemins de fichiers explicites a spark.read.parquet evite ce listing de dossier.
    val partFiles = Option(new java.io.File(path).listFiles((_, name) =>
      name.startsWith("part-") && name.endsWith(".parquet")
    )).getOrElse(Array.empty).map(_.getPath).sorted

    spark.read
      .parquet(partFiles: _*)
      .as[Product]
  }

  /** merchants.csv : schema laisse a l'inference de Spark, comme exige par l'enonce. */
  def readMerchants(path: String): Dataset[Merchant] = {
    spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(path)
      .as[Merchant]
  }

  // ---------------------------------------------------------------------
  // QUESTION 2.2 - VALIDATION
  // ---------------------------------------------------------------------

  def validateTransactions(ds: Dataset[Transaction]): Dataset[Transaction] =
    ds.filter($"amount" > 0 && length($"timestamp") === 14)
      .as[Transaction]

  def validateUsers(ds: Dataset[User]): Dataset[User] =
    ds.filter($"age".between(16, 100) && $"annual_income" > 0)
      .as[User]

  def validateProducts(ds: Dataset[Product]): Dataset[Product] =
    ds.filter($"price" > 0 && $"rating".between(1, 5))
      .as[Product]

  def validateMerchants(ds: Dataset[Merchant]): Dataset[Merchant] =
    ds.filter($"commission_rate".between(0, 1))
      .as[Merchant]

  // ---------------------------------------------------------------------
  // QUESTION 2.3 - CHARGEMENT SECURISE + RESUME (essai/erreur + comptages)
  // ---------------------------------------------------------------------

  /**
   * Charge et valide un dataset, avec gestion d'erreur et resume avant/apres.
   * label sert uniquement a l'affichage (ex: "Transactions").
   */
  def loadAndValidate[T](
      label: String,
      reader: () => Dataset[T],
      validator: Dataset[T] => Dataset[T]
  ): Option[Dataset[T]] = {
    try {
      val raw = reader()
      val rawCount = raw.count()
      val valid = validator(raw)
      val validCount = valid.count()
      println(s"[$label] lignes lues avant validation : $rawCount")
      println(s"[$label] lignes valides apres validation : $validCount")
      if (rawCount > validCount) {
        println(s"[$label] ${rawCount - validCount} ligne(s) rejetee(s) par la validation")
      }
      Some(valid)
    } catch {
      case e: java.io.FileNotFoundException =>
        println(s"[$label] ERREUR : fichier introuvable -> ${e.getMessage}")
        None
      case e: org.apache.spark.sql.AnalysisException =>
        println(s"[$label] ERREUR : structure incorrecte -> ${e.getMessage}")
        None
      case e: Throwable =>
        // Throwable (pas Exception) : couvre aussi les erreurs d'environnement comme
        // UnsatisfiedLinkError (ex. winutils manquant sous Windows), qui sinon
        // remontent sans etre attrapees et font planter tout le pipeline.
        println(s"[$label] ERREUR inattendue -> ${e.getMessage}")
        None
    }
  }
}
