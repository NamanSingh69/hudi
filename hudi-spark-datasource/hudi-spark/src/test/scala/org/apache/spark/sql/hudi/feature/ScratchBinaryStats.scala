package org.apache.spark.sql.hudi.feature

import org.apache.hudi.testutils.HoodieClientTestUtils.createMetaClient

import org.apache.spark.sql.hudi.common.HoodieSparkSqlTestBase

/** Scratch: the same query with and without data skipping. */
class ScratchBinaryStats extends HoodieSparkSqlTestBase {

  private val kinds = Seq(
    ("binary", Seq("X'01'", "X'7F'", "X'FF'")),
    ("string", Seq("'a'", "'\uFF21'", "'\uD83D\uDE00'")))

  test("scratch probe") {
    for ((sqlType, v) <- kinds; tableType <- Seq("cow", "mor"); partitioned <- Seq(false, true); layout <- Seq("one", "update", "files")) {
      withTempDir { tmp =>
        val t = generateTableName
        val what = s"$sqlType $tableType partitioned=$partitioned $layout"
        try {
          withSQLConf(
            "hoodie.metadata.enable" -> "true",
            "hoodie.metadata.index.column.stats.enable" -> "true",
            "hoodie.metadata.index.partition.stats.enable" -> partitioned.toString,
            "hoodie.parquet.small.file.limit" -> "0",
            "hoodie.compact.inline" -> "false",
            "hoodie.compact.schedule.inline" -> "false",
            "hoodie.fileIndex.dataSkippingFailureMode" -> "strict") {
            spark.sql(
              s"""create table $t (id int, b $sqlType, ts long, dt string) using hudi
                 | tblproperties (primaryKey = 'id', type = '$tableType', orderingFields = 'ts')
                 | ${if (partitioned) "partitioned by (dt)" else ""}
                 | location '${tmp.getCanonicalPath}'""".stripMargin)
            layout match {
              case "one" =>
                spark.sql(s"insert into $t select /*+ coalesce(1) */ * from values (1, ${v(0)}, 1L, 'p'), (2, ${v(1)}, 1L, 'p'), (3, ${v(2)}, 1L, 'p')")
              case "update" =>
                spark.sql(s"insert into $t select /*+ coalesce(1) */ * from values (1, ${v(1)}, 1L, 'p'), (2, ${v(1)}, 1L, 'p'), (3, ${v(1)}, 1L, 'p')")
                spark.sql(s"update $t set b = case when id = 1 then ${v(0)} when id = 2 then ${v(1)} else ${v(2)} end, ts = 2")
              case "files" =>
                v.zipWithIndex.foreach { case (x, i) => spark.sql(s"insert into $t values (${i + 1}, $x, 1L, 'p')") }
            }
            val version = createMetaClient(spark, tmp.getCanonicalPath).getTableConfig.getTableVersion
            val filters = v.flatMap(x => Seq(s"b = $x", s"b >= $x", s"b <= $x", s"b > $x", s"b < $x", s"b in ($x)"))
            def run(skip: Boolean): Seq[Seq[Int]] = withSQLConf("hoodie.enable.data.skipping" -> skip.toString) {
              spark.sql(s"alter table $t set tblproperties ('hoodie.enable.data.skipping' = '$skip')")
              spark.catalog.refreshTable(t)
              filters.map(f => spark.sql(s"select id from $t where $f").collect().map(_.getInt(0)).toSeq.sorted)
            }
            for (((f, off), on) <- filters.zip(run(false)).zip(run(true))) {
              println(s"PROBE ${if (off == on) "same" else "DIFFERENT"} v$version $what | $f | off=${off.mkString(",")} on=${on.mkString(",")}")
            }
          }
        } catch {
          case e: Throwable => println(s"PROBE ERROR $what ${e.getClass.getSimpleName} ${String.valueOf(e.getMessage).take(300).replace('\n', ' ')}")
        }
      }
    }
  }
}
