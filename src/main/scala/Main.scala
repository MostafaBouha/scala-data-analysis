import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import ChartUtils._
import java.io.File
import java.awt.Desktop

object Main extends App {
  val spark = SparkSession.builder()
    .appName("AnalyseDataset")
    .master("local[*]")
    .getOrCreate()

  val df = spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv("data.csv")

  val numericCols = df.schema.fields
    .filter(f => f.dataType.simpleString.matches("int|double|float|long"))
    .map(_.name)

  val cleaned = df.na.drop(numericCols)
  val casted = numericCols.foldLeft(cleaned) { (tempDF, colName) =>
    tempDF.withColumn(colName, col(colName).cast("double"))
  }

  val nonConstantCols = numericCols.filter { colName =>
    casted.select(colName).distinct().count() > 1
  }

  val arg = if (args.nonEmpty) args(0) else ""

  arg match {
    case "1" =>
      println("📈 Analyse univariée")
      nonConstantCols.foreach { col =>
        histogram(casted, col)
        val file = new File(s"hist_$col.png")
        if (file.exists && Desktop.isDesktopSupported) {
          Desktop.getDesktop.open(file)
        }
      }

    case "2" =>
      println("🔗 Corrélations bivariées")
      val corrMatrix = nonConstantCols.map { col1 =>
        nonConstantCols.map { col2 =>
          val subset = casted.select(col1, col2).na.drop()
          subset.stat.corr(col1, col2)
        }.toArray
      }.toArray
      correlationHeatmap(corrMatrix, nonConstantCols)

    case "3" =>
      println("📤 Export des corrélations")
      import spark.implicits._
      val correlations = for {
        col1 <- nonConstantCols
        col2 <- nonConstantCols if col1 != col2
      } yield {
        val subset = casted.select(col1, col2).na.drop()
        val corr = subset.stat.corr(col1, col2)
        (col1, col2, corr)
      }

      correlations.toSeq.toDF("col1", "col2", "correlation")
        .write.option("header", "true").mode("overwrite").csv("correlations.csv")

      println("✅ Corrélations exportées dans 'correlations.csv'")

    case _ =>
      println("❌ Argument invalide. Utilise :")
      println("  sbt \"run 1\"  → Analyse univariée")
      println("  sbt \"run 2\"  → Corrélations")
      println("  sbt \"run 3\"  → Export CSV")
  }

  spark.stop()
}