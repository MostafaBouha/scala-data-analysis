import org.knowm.xchart.{CategoryChartBuilder, BitmapEncoder}
import org.apache.spark.sql.DataFrame
import scala.jdk.CollectionConverters._

object ChartUtils {

  def histogram(df: DataFrame, colName: String): Unit = {
    val data = df.select(colName).rdd.map(_.getDouble(0)).collect()
    val bins = 30
    val min = data.min
    val max = data.max
    val step = (max - min) / bins
    val bucketEdges = Array.tabulate(bins + 1)(i => min + i * step)
    val counts = Array.fill(bins)(0)

    data.foreach { value =>
      val index = ((value - min) / step).toInt
      if (index >= 0 && index < bins) counts(index) += 1
    }

    // ✅ Conversion explicite vers java.lang.Double
    val xData = bucketEdges.dropRight(1).map(java.lang.Double.valueOf).toList.asJava
    val yData = counts.map(c => java.lang.Double.valueOf(c.toDouble)).toList.asJava

    val chart = new CategoryChartBuilder()
      .width(800).height(600)
      .title(s"Histogramme de $colName")
      .xAxisTitle(colName).yAxisTitle("Fréquence")
      .build()

    chart.addSeries("Fréquence", xData, yData)

    BitmapEncoder.saveBitmap(chart, s"hist_$colName", BitmapEncoder.BitmapFormat.PNG)
  }

  def correlationHeatmap(corrMatrix: Array[Array[Double]], labels: Seq[String]): Unit = {
    println("📌 Heatmap non supportée directement par XChart. Export CSV recommandé ou utiliser Smile pour visualiser.")
  }
}