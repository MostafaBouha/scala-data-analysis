import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object BivariateAnalysis {
  def run(df: DataFrame, cols: Seq[String]): Unit = {
    val spark = df.sparkSession
    import spark.implicits._

    val correlations = for {
      col1 <- cols
      col2 <- cols if col1 != col2
    } yield {
      val subset = df.select(col1, col2).na.drop()
      val corr = subset.stat.corr(col1, col2)
      println(s"🔗 Corrélation entre $col1 et $col2 : $corr")
      (col1, col2, corr)
    }

    correlations.toDF("col1", "col2", "correlation")
      .write.option("header", "true").csv("correlations.csv")
  }
}