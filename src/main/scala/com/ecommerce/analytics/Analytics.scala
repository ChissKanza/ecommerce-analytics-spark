package com.ecommerce.analytics

import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

class Analytics(spark: SparkSession) {

  import spark.implicits._

  // ---------------------------------------------------------------------
  // QUESTION 4.1 - Rapport detaille par marchand
  // ---------------------------------------------------------------------

  def merchantReport(enriched: DataFrame): DataFrame = {

    // KPI de base par marchand
    val baseKpi = enriched.groupBy("merchant_id", "name", "merchant_category", "region")
      .agg(
        sum("amount").as("total_revenue"),
        count("*").as("transaction_count"),
        countDistinct("user_id").as("unique_customers"),
        avg("amount").as("avg_transaction_amount"),
        (sum("amount") * first("commission_rate")).as("total_commission")
      )

    // Classement par CA, dans la categorie et dans la region (Window function)
    val categoryWindow = Window.partitionBy("merchant_category").orderBy(desc("total_revenue"))
    val regionWindow = Window.partitionBy("region").orderBy(desc("total_revenue"))

    val ranked = baseKpi
      .withColumn("rank_in_category", rank().over(categoryWindow))
      .withColumn("rank_in_region", rank().over(regionWindow))

    // Repartition des ventes par tranche d'age, par marchand (colonnes pivotees)
    val salesByAgeBracket = enriched.groupBy("merchant_id")
      .pivot("age_bracket")
      .agg(sum("amount"))
      .na.fill(0)

    ranked.join(salesByAgeBracket, Seq("merchant_id"), "left")
  }

  // ---------------------------------------------------------------------
  // QUESTION 4.2 - Analyse de cohortes utilisateurs
  // ---------------------------------------------------------------------

  def cohortAnalysis(enriched: DataFrame): DataFrame = {

    // Mois de la premiere transaction, par utilisateur
    val firstTransactionMonth = enriched
      .withColumn("transaction_month", date_format(
        to_timestamp($"timestamp", "yyyyMMddHHmmss"), "yyyy-MM"
      ))
      .groupBy("user_id")
      .agg(min("transaction_month").as("cohort_month"))

    // Chaque transaction rattachee a la cohorte (mois de 1ere transaction) de son utilisateur
    val withCohort = enriched
      .withColumn("transaction_month", date_format(
        to_timestamp($"timestamp", "yyyyMMddHHmmss"), "yyyy-MM"
      ))
      .join(firstTransactionMonth, Seq("user_id"), "inner")

    // Nombre d'utilisateurs actifs par cohorte et par mois d'activite -> mesure la retention
    withCohort.groupBy("cohort_month", "transaction_month")
      .agg(
        countDistinct("user_id").as("active_users"),
        sum("amount").as("cohort_revenue")
      )
      .orderBy("cohort_month", "transaction_month")
  }
}
