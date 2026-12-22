name := "EcommerceAnalytics"
version := "0.1"
scalaVersion := "2.12.18"

libraryDependencies ++= Seq(
  // "provided" : fournies par le cluster au moment du spark-submit, donc exclues du jar
  // assemblé (sbt assembly) pour éviter les conflits de classes avec Spark. Réintégrées
  // pour "sbt run" via le réglage Compile / run ci-dessous.
  "org.apache.spark" %% "spark-core" % "3.5.5" % "provided",
  "org.apache.spark" %% "spark-sql"  % "3.5.5" % "provided",
  "com.typesafe"     %  "config"     % "1.4.3"
)

Compile / run := Defaults.runTask(Compile / fullClasspath, Compile / run / mainClass, Compile / run / runner).evaluated

assembly / mainClass := Some("com.ecommerce.analytics.MainApp")
assembly / assemblyMergeStrategy := {
  case PathList("META-INF", _*) => MergeStrategy.discard
  case _                        => MergeStrategy.first
}

// Permet de transmettre les options JVM nécessaires à Java 17
fork := true

javaOptions ++= Seq(
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
)
