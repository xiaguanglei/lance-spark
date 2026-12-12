/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.lance.spark.search

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}
import org.junit.jupiter.api.Assertions.{assertEquals, assertThrows, assertTrue}
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.lance.index.DistanceType
import org.lance.spark.{LanceDataset, LanceRef, LanceSparkReadOptions}
import org.lance.spark.utils.Utils

import java.nio.file.Path

class LanceFragmentRefinementTest {
  @Test
  def matchesUnpartitionedRefinement(@TempDir root: Path): Unit = {
    val spark = SparkSession.builder()
      .master("local[2]")
      .appName("lance-fragment-refinement-test")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "3")
      .config("spark.sql.catalog.batch", "org.lance.spark.LanceNamespaceSparkCatalog")
      .config("spark.sql.catalog.batch.impl", "dir")
      .config("spark.sql.catalog.batch.root", root.toString)
      .getOrCreate()
    try {
      import spark.implicits._
      val table = "batch.default.items"
      spark.sql("CREATE NAMESPACE IF NOT EXISTS batch.default")
      spark.sql(
        s"""CREATE TABLE $table (id INT NOT NULL, vector ARRAY<FLOAT> NOT NULL)
           |USING lance TBLPROPERTIES (
           |  'vector.arrow.fixed-size-list.size' = '2', 'enable_stable_row_ids' = 'true')
           |""".stripMargin)
      for (fragment <- 0 until 3) {
        val start = fragment * 3
        spark.sql(
          s"""INSERT INTO $table SELECT CAST(id AS INT), array(CAST(id AS FLOAT), CAST(id AS FLOAT))
             |FROM range($start, ${start + 3}, 1, 1)""".stripMargin)
      }
      val catalog = spark.sessionState.catalogManager.catalog("batch").asInstanceOf[TableCatalog]
      val lance = catalog.loadTable(Identifier.of(Array("default"), "items"))
        .asInstanceOf[LanceDataset]
      val latest = LanceSparkReadOptions.from(lance.readOptions().getDatasetUri)
      val rowIds = spark.sql(s"SELECT _rowid, _rowaddr FROM $table ORDER BY id").collect()
      assertTrue(rowIds.exists(row => row.getLong(0) != row.getLong(1)))
      val shared = Seq(0, 2, 3, 5, 6, 8, 2).map(index => rowIds(index).getLong(0))
      val candidates = Seq(
        (1L, Seq(2.5f, 2.5f), shared),
        (2L, Seq(6.1f, 6.1f), shared),
        (3L, Seq(0f, 0f), Seq.empty[Long]))
        .toDF("queryId", "vector", "candidateRowIds").repartition(2)
      val k = 3
      val metric = DistanceType.L2
      assertThrows(
        classOf[IllegalArgumentException],
        () =>
          LanceFragmentRefinement.refine(candidates, latest, "vector", metric, k, 3))
      val dataset = Utils.openDatasetBuilder(latest).build()
      val (options, expected) =
        try {
          assertEquals(3, dataset.getFragments.size())
          val readOptions = latest.withRef(LanceRef.ofMain(dataset.getVersion.getId))
          val queryVectors = Array(Array(2.5f, 2.5f), Array(6.1f, 6.1f))
          val result = dataset.refineVectorCandidates(
            "vector",
            metric,
            queryVectors,
            Array(shared.toArray, shared.toArray),
            k)
          (readOptions, result)
        } finally {
          dataset.close()
        }
      val actual = LanceFragmentRefinement.refine(candidates, options, "vector", metric, k, 3)
        .orderBy("queryId", "rank").collect()
      assertEquals(2 * k, actual.length)
      for (query <- expected.indices; offset <- 0 until k) {
        val hit = actual(query * k + offset)
        assertEquals(query.toLong + 1, hit.getLong(0))
        assertEquals(expected(query)(offset).getRowId, hit.getLong(1))
        assertEquals(expected(query)(offset).getDistance, hit.getFloat(2))
        assertEquals(offset + 1, hit.getInt(3))
      }
    } finally {
      spark.stop()
    }
  }
}
