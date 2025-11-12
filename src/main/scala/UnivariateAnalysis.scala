import org.apache.spark.sql.DataFrame

object UnivariateAnalysis {
  def run(df: DataFrame, cols: Seq[String]): Unit = {
    cols.foreach { colName =>
      println(s"\n📊 Statistiques pour $colName")
      df.describe(colName).show()
    }
  }
}