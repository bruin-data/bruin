import java.io.{BufferedInputStream, BufferedOutputStream, DataInputStream, DataOutputStream, FileInputStream, FileOutputStream}
import java.nio.file.{Files, Paths}
import com.amazon.deequ.anomalydetection.OnlineNormalStrategy

object Deequ extends App {
  val root = Paths.get(sys.env("MARKET"))
  val rows = scala.io.Source.fromFile(root.resolve("deequ.csv").toFile).getLines.toVector
  val grid = Vector("3", "1.5", "2", "2.5", "3.5", "4", "4.5", "5", "5.5", "6", "7", "8", "10", "12", "15", "20")
  var seconds = 0.0
  for (cut <- grid) {
    val model = if (cut == "3") OnlineNormalStrategy() else OnlineNormalStrategy(Some(cut.toDouble), Some(cut.toDouble))
    val in = new DataInputStream(new BufferedInputStream(new FileInputStream(root.resolve("values.bin").toFile)))
    val out = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(root.resolve(s"deequ-$cut.bin").toFile)))
    for (line <- rows) {
      val Array(group, size, prefix) = line.split(",")
      val y = Vector.fill(size.toInt)(java.lang.Double.longBitsToDouble(java.lang.Long.reverseBytes(in.readLong())))
      val start = System.nanoTime()
      val flags = new Array[Boolean](y.length)
      // The search begins after history. Ensure even the shortest prefix
      // exceeds the strategy's default 10% warm-up for every block.
      val stride = math.min(prefix.toInt * 4, 256)
      for (i <- prefix.toInt until y.length by stride) {
        val from = math.max(0, i-512)
        val block = y.slice(from, i+stride)
        for ((idx, _) <- model.detect(block, (i-from, block.size))) flags(from+idx) = true
      }
      if (group != "nab" && cut == "3") seconds += (System.nanoTime()-start)/1e9
      flags.foreach(b => out.writeLong(if (b) java.lang.Long.reverseBytes(java.lang.Double.doubleToLongBits(1.0)) else 0L))
    }
    in.close()
    out.close()
  }
  // Deequ gives every detection confidence 1.0, with no continuous score.
  Files.copy(root.resolve("deequ-3.bin"), root.resolve("deequ.bin"), java.nio.file.StandardCopyOption.REPLACE_EXISTING)
  val cfg = s"""{"Default":3,"Grid":[${grid.mkString(",")}],"Seconds":$seconds,"Alerts":true}"""
  Files.write(root.resolve("deequ.config"), cfg.getBytes("UTF-8"))
}
