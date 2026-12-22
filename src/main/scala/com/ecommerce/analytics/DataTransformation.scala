package com.ecommerce.analytics

import org.apache.spark.sql.{SparkSession, DataFrame, Dataset}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.types._
import com.ecommerce.models.{Transaction, User, Product, Merchant, TimeFeatures}

class DataTransformation(spark: SparkSession) {

  import spark.implicits._

  // ---------------------------------------------------------------------
  // QUESTION 3.1 - UDF extractTimeFeatures
  // ---------------------------------------------------------------------
  // timestamp format : yyyyMMddHHmmss (14 caracteres), ex: 20240701021822

  private val extractTimeFeaturesUdf = udf((ts: String) => {
    val year   = ts.substring(0, 4).toInt
    val month  = ts.substring(4, 6).toInt
    val day    = ts.substring(6, 8).toInt
    val hour   = ts.substring(8, 10).toInt

    val cal = java.util.Calendar.getInstance()
    cal.set(year, month - 1, day)
    val dayOfWeekNum = cal.get(java.util.Calendar.DAY_OF_WEEK) // 1=dimanche ... 7=samedi

    val dayNames = Map(
      1 -> "Sunday", 2 -> "Monday", 3 -> "Tuesday", 4 -> "Wednesday",
      5 -> "Thursday", 6 -> "Friday", 7 -> "Saturday"
    )
    val monthNames = Map(
      1 -> "January", 2 -> "February", 3 -> "March", 4 -> "April",
      5 -> "May", 6 -> "June", 7 -> "July", 8 -> "August",
      9 -> "September", 10 -> "October", 11 -> "November", 12 -> "December"
    )

    val dayName = dayNames(dayOfWeekNum)
    val monthName = monthNames(month)
    val isWeekend = if (dayOfWeekNum == 1 || dayOfWeekNum == 7) 1 else 0

    val dayPeriod =
      if (hour >= 6 && hour < 12) "Morning"
      else if (hour >= 12 && hour < 18) "Afternoon"
      else if (hour >= 18 && hour < 22) "Evening"
      else "Night"

    val isWorkingHours = if (hour >= 9 && hour < 17) 1 else 0

    TimeFeatures(hour, dayName, monthName, isWeekend, dayPeriod, isWorkingHours)
  })

  // ---------------------------------------------------------------------
  // QUESTION 3.2 - enrichTransactionData
  // ---------------------------------------------------------------------

  def enrichTransactionData(
      transactions: Dataset[Transaction],
      users: Dataset[User],
      products: Dataset[Product],
      merchants: Dataset[Merchant]
  ): DataFrame = {

    // 1. Jointures
    val transactionsBeforeJoin = transactions.count()

    // Product a aussi des colonnes "name" et "merchant_id" : sans renommage/suppression,
    // le DataFrame final contient deux colonnes "name" et deux "merchant_id" (ambigues),
    // ce qui ne plante pas a la jointure mais fait echouer le premier groupBy en aval.
    val productsForJoin = products
      .withColumnRenamed("category", "product_category")
      .withColumnRenamed("name", "product_name")
      .drop("merchant_id")

    val joined = transactions
      .join(users, Seq("user_id"), "inner")
      .join(productsForJoin, Seq("product_id"), "inner")
      .join(broadcast(merchants).withColumnRenamed("category", "merchant_category"), Seq("merchant_id"), "inner")
      .persist(org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK_SER)

    val transactionsAfterJoin = joined.count()
    val droppedByJoin = transactionsBeforeJoin - transactionsAfterJoin
    if (droppedByJoin > 0) {
      println(s"[Enrichissement] $droppedByJoin transaction(s) ecartee(s) par les jointures (user_id/product_id/merchant_id introuvable)")
    }

    // 2. UDF de caracteristiques temporelles
    val withTimeFeatures = joined
      .withColumn("time_features", extractTimeFeaturesUdf($"timestamp"))
      .withColumn("hour", $"time_features.hour")
      .withColumn("day_of_week", $"time_features.day_of_week")
      .withColumn("month", $"time_features.month")
      .withColumn("is_weekend", $"time_features.is_weekend")
      .withColumn("day_period", $"time_features.day_period")
      .withColumn("is_working_hours", $"time_features.is_working_hours")
      .drop("time_features")

    joined.unpersist()

    // 3. Window functions : rang et nombre total de transactions par utilisateur
    // orderBy avec transaction_id en tie-breaker : deux transactions du meme utilisateur
    // peuvent partager le meme timestamp (resolution a la seconde), et row_number() sans
    // second critere de tri n'est pas deterministe dans ce cas.
    val userWindow = Window.partitionBy("user_id").orderBy("timestamp", "transaction_id")
    val userCountWindow = Window.partitionBy("user_id")

    val withUserStats = withTimeFeatures
      .withColumn("transaction_rank", row_number().over(userWindow))
      .withColumn("total_transactions_user", count("*").over(userCountWindow))

    // 4. Tranche d'age
    val withAgeBracket = withUserStats.withColumn("age_bracket",
      when($"age" <= 25, "Jeune")
        .when($"age".between(26, 44), "Adulte")
        .when($"age".between(45, 64), "Age Moyen")
        .otherwise("Senior")
    )

    withAgeBracket
  }

  // ---------------------------------------------------------------------
  // QUESTION 3.3 - Analyse par partition Window (fenetre glissante 7 jours)
  // ---------------------------------------------------------------------

  def addRollingWindowFeatures(enriched: DataFrame): DataFrame = {

    // Conversion du timestamp texte en epoch (secondes) pour permettre un rangeBetween temporel
    val withEpoch = enriched.withColumn(
      "ts_epoch",
      unix_timestamp($"timestamp", "yyyyMMddHHmmss")
    )

    val sevenDaysInSeconds = 7L * 24L * 60L * 60L

    // Fenetre glissante : toutes les transactions du meme utilisateur
    // dont l'horodatage tombe dans les 7 jours precedant (inclus) la ligne courante
    val rollingWindow = Window
      .partitionBy("user_id")
      .orderBy("ts_epoch")
      .rangeBetween(-sevenDaysInSeconds, 0)

    val withRollingAmount = withEpoch
      .withColumn("rolling_7d_amount", sum($"amount").over(rollingWindow))

    // Jours distincts avec transaction sur la fenetre glissante de 7 jours
    val withDateCol = withRollingAmount.withColumn(
      "transaction_date",
      to_date(to_timestamp($"timestamp", "yyyyMMddHHmmss"))
    )

    val withDistinctDays = withDateCol
      .withColumn("distinct_days_7d", size(collect_set($"transaction_date").over(rollingWindow)))
      .withColumn("is_active_user", when($"distinct_days_7d" >= 5, 1).otherwise(0))
      .drop("ts_epoch")

    withDistinctDays
  }
}
