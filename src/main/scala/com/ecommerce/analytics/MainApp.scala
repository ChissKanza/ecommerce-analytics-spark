package com.ecommerce.analytics

import org.apache.spark.sql.SparkSession
import org.apache.spark.storage.StorageLevel
import com.typesafe.config.ConfigFactory

object MainApp {

  def main(args: Array[String]): Unit = {

    System.setProperty("io.native.lib.available", "false")
    
    val config = ConfigFactory.load()
    val appName = config.getString("app.name")
    val master = config.getString("app.master")

    val transactionsPath = config.getString("app.data.input.transactions")
    val usersPath = config.getString("app.data.input.users")
    val productsPath = config.getString("app.data.input.products")
    val merchantsPath = config.getString("app.data.input.merchants")
    val outputDir = config.getString("app.data.output.directory")

    val spark = SparkSession.builder()
      .appName("EcommerceAnalytics")
      .master("local[*]")
      .config("spark.hadoop.io.native.lib.available", "false") // Contourne l'erreur UnsatisfiedLinkError
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try {
      val ingestion = new DataIngestion(spark)
      val transformation = new DataTransformation(spark)
      val analytics = new Analytics(spark)

      // --- PARTIE 2 : Ingestion + validation ---
      val transactionsOpt = ingestion.loadAndValidate(
        "Transactions",
        () => ingestion.readTransactions(transactionsPath),
        ingestion.validateTransactions
      )
      val usersOpt = ingestion.loadAndValidate(
        "Users",
        () => ingestion.readUsers(usersPath),
        ingestion.validateUsers
      )
      val productsOpt = ingestion.loadAndValidate(
        "Products",
        () => ingestion.readProducts(productsPath),
        ingestion.validateProducts
      )
      val merchantsOpt = ingestion.loadAndValidate(
        "Merchants",
        () => ingestion.readMerchants(merchantsPath),
        ingestion.validateMerchants
      )

      (transactionsOpt, usersOpt, productsOpt, merchantsOpt) match {
        case (Some(transactions), Some(users), Some(products), Some(merchants)) =>

          // --- PARTIE 5 : Optimisation stockage ---
          // Les datasets reutilises plusieurs fois sont mis en cache
          val cachedTransactions = transactions.persist(StorageLevel.MEMORY_AND_DISK_SER)
          val cachedUsers = users.cache()

          // --- PARTIE 3 : Transformations avancees ---
          val enriched = transformation.enrichTransactionData(
            cachedTransactions, cachedUsers, products, merchants
          )
          val withRolling = transformation.addRollingWindowFeatures(enriched)
            .persist(StorageLevel.MEMORY_AND_DISK_SER)

          println("=== APERCU DES DONNEES ENRICHIES ===")
          withRolling.show(10, truncate = false)

          // --- PARTIE 4 : Analytique business ---
          val merchantKpi = analytics.merchantReport(withRolling)
          println("=== RAPPORT PAR MARCHAND ===")
          merchantKpi.show(20, truncate = false)

          val cohorts = analytics.cohortAnalysis(withRolling)
          println("=== ANALYSE DE COHORTES ===")
          cohorts.show(20, truncate = false)

          // --- Sauvegarde des resultats (CSV + Parquet) ---
          merchantKpi.write.mode("overwrite").option("header", "true")
            .csv(s"$outputDir/csv/merchant_report")
          merchantKpi.write.mode("overwrite")
            .parquet(s"$outputDir/parquet/merchant_report")

          cohorts.write.mode("overwrite").option("header", "true")
            .csv(s"$outputDir/csv/cohort_analysis")
          cohorts.write.mode("overwrite")
            .parquet(s"$outputDir/parquet/cohort_analysis")

          // --- Liberation explicite du cache ---
          cachedTransactions.unpersist()
          cachedUsers.unpersist()
          withRolling.unpersist()

          println("=== PIPELINE TERMINE AVEC SUCCES ===")

        case _ =>
          println("ERREUR : au moins une source de donnees n'a pas pu etre chargee/validee. Pipeline interrompu.")
      }

    } catch {
      case e: Throwable =>
        println(s"ERREUR GLOBALE DU PIPELINE : ${e.getMessage}")
        e.printStackTrace()
    } finally {
      spark.stop()
    }
  }
}
