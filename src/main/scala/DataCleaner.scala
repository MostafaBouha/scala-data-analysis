import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object DataCleaner {
  def clean(df: DataFrame, numericCols: Seq[String]): DataFrame = {
    val dropped = df.na.drop(numericCols)
    numericCols.foldLeft(dropped) { (tempDF, colName) =>
      tempDF.withColumn(colName, col(colName).cast("double"))
    }
  }

  def nonConstantCols(df: DataFrame, numericCols: Seq[String]): Seq[String] = {
    numericCols.filter(colName => df.select(colName).distinct().count() > 1)
  }
}