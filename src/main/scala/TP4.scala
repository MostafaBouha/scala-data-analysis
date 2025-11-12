import org.apache.spark.sql.{SparkSession, Row}
import org.apache.spark.sql.functions._
import org.apache.log4j.{Level, Logger}

object TP4 extends App {
  // 🔇 Réduction des logs Spark
  Logger.getLogger("org").setLevel(Level.ERROR)
  Logger.getLogger("akka").setLevel(Level.ERROR)

  val spark = SparkSession.builder()
    .appName("TP1 - Analyse du dataset")
    .master("local[*]")
    .getOrCreate()

  val df = spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("data.csv")

  println(s"Axes : lignes = ${df.count()}, colonnes = ${df.columns.mkString(", ")}")
  val shape = (df.count(), df.columns.length)
  println(s"Shape : ${shape._1} lignes, ${shape._2} colonnes")
  println(s"Size : ${shape._1 * shape._2} éléments")

  println("Head (10 premières lignes) :")
  df.show(10)

  val totalRows = df.count().toInt
  val tailRows = df.rdd.zipWithIndex().filter(_._2 >= totalRows - 10).map(_._1)
  spark.createDataFrame(tailRows, df.schema).show()

  df.select(df.columns.take(3).map(col): _*).show(5)
  df.select(df.columns.takeRight(3).map(col): _*).show(5)

  df.printSchema()
  df.describe().show()

  val numericCols = df.schema.fields
    .filter(f => f.dataType.simpleString.matches("int|double|float|long"))
    .map(_.name)

  numericCols.foreach { colName =>
    val colData = df.select(col(colName)).na.drop()

    val meanVal = try colData.agg(mean(colName)).first().get(0) catch { case _: Throwable => "N/A" }
    val quantiles = try colData.stat.approxQuantile(colName, Array(0.25, 0.5, 0.75), 0.0) catch { case _: Throwable => Array.empty[Double] }
    val q1 = if (quantiles.length > 0) quantiles(0) else Double.NaN
    val median = if (quantiles.length > 1) quantiles(1) else Double.NaN
    val q3 = if (quantiles.length > 2) quantiles(2) else Double.NaN

    val mode = try {
      val rows = colData.groupBy(col(colName)).count().orderBy(desc("count")).take(1)
      if (rows.nonEmpty) rows(0).get(0) else "N/A"
    } catch { case _: Throwable => "N/A" }

    println(s"$colName → Moyenne: $meanVal, Médiane: $median, Q1: $q1, Q3: $q3, Mode: $mode")
  }

  numericCols.foreach { colName =>
    try {
      val statsDF = df.select(col(colName)).na.drop().agg(
        min(colName), max(colName),
        variance(colName), stddev(colName)
      )
      if (!statsDF.head(1).isEmpty) {
        val row = statsDF.first()
        println(s"$colName → Min: ${row.get(0)}, Max: ${row.get(1)}, Var: ${row.get(2)}, Std: ${row.get(3)}")
      } else {
        println(s"$colName → Aucune donnée disponible pour les stats")
      }
    } catch {
      case _: Throwable => println(s"$colName → Erreur lors du calcul des stats")
    }
  }

  numericCols.foreach { colName =>
    try {
      val statsDF = df.select(col(colName)).na.drop().agg(
        kurtosis(colName), skewness(colName)
      )
      if (!statsDF.head(1).isEmpty) {
        val row = statsDF.first()
        println(s"$colName → Kurtosis: ${row.get(0)}, Skewness: ${row.get(1)}")
      } else {
        println(s"$colName → Aucune donnée disponible pour kurtosis/skewness")
      }
    } catch {
      case _: Throwable => println(s"$colName → Erreur lors du calcul de kurtosis/skewness")
    }
  }

  spark.stop()
  System.exit(0) // ✅ Sortie propre sans erreur
}