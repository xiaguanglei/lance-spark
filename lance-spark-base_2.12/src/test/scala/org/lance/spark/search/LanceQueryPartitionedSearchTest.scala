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

import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.{Float4Vector, IntVector, VectorSchemaRoot}
import org.apache.arrow.vector.complex.FixedSizeListVector
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.{ArrowType, Field, FieldType, Schema}
import org.apache.spark.sql.SparkSession
import org.junit.jupiter.api.Assertions.{assertEquals, assertThrows}
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.lance.{Dataset, WriteParams}
import org.lance.index.{DistanceType, IndexOptions, IndexParams, IndexType}
import org.lance.index.vector.VectorIndexParams
import org.lance.spark.LanceSparkReadOptions
import org.lance.spark.utils.Utils
import org.lance.spark.write.SingleBatchArrowReader

import java.nio.file.Path
import java.util.{Arrays, Collections}

class LanceQueryPartitionedSearchTest {
  @Test
  def searchesMixedCoverageAcrossBatches(@TempDir root: Path): Unit = {
    val uri = root.resolve("batch.lance").toString
    writeFixture(uri, 0, 64)
    val options = LanceSparkReadOptions.from(uri)
    val ds = Utils.openDatasetBuilder(options).build()
    try {
      val params = IndexParams.builder()
        .setVectorIndexParams(VectorIndexParams.ivfFlat(2, DistanceType.L2)).build()
      ds.createIndex(IndexOptions.builder(
        Collections.singletonList("vector"),
        IndexType.IVF_FLAT,
        params).build())
    } finally ds.close()
    writeFixture(uri, 64, 4)

    val spark = SparkSession.builder().master("local[2]")
      .appName("query-partitioned-search").config("spark.ui.enabled", "false")
      .config("spark.sql.codegen.fallback", "false").getOrCreate()
    try {
      import spark.implicits._
      // Each partition has a two-key batch and a singleton tail. Repeated keys retain their IDs.
      val keys = Seq(8, 64, 8, 11, 66, 5)
      val input = spark.sparkContext.parallelize(keys.zipWithIndex, 2).map {
        case (value, id) => (id.toLong, Seq(value + 0.25f, 1.0f))
      }.toDF("queryId", "vector")
      val hits = LanceQueryPartitionedSearch.search(
        input,
        options,
        "vector",
        2,
        batchSize = 2,
        nprobes = Some(2),
        metric = Some(DistanceType.L2))
      assertEquals(2, hits.rdd.getNumPartitions)
      val writer = Utils.openDatasetBuilder(options).build()
      try writer.delete("id = 8")
      finally writer.close()

      // Stop while the first scanner still owns Arrow buffers, then run the full action.
      assertEquals(1, hits.take(1).length)
      val actual = hits.orderBy("queryId", "rank").collect()
      assertEquals(keys.size * 2, actual.length)
      for ((key, index) <- keys.zipWithIndex; offset <- 0 until 2) {
        val hit = actual(2 * index + offset)
        assertEquals(index.toLong, hit.getLong(0))
        assertEquals(key.toLong + offset, hit.getLong(1))
        assertEquals(if (offset == 0) 0.0625f else 0.5625f, hit.getFloat(2), 0.0001f)
        assertEquals(1 + offset, hit.getInt(3))
      }
      val filtered = LanceQueryPartitionedSearch.search(
        input,
        options,
        "vector",
        1,
        nprobes = Some(2),
        prefilter = Some("id >= 65"))
      assertEquals(
        Seq(65L, 65L, 65L, 65L, 66L, 65L),
        filtered.orderBy("queryId").collect().map(_.getLong(1)).toList)
      assertEquals(
        0L,
        LanceQueryPartitionedSearch.search(
          input,
          options,
          "vector",
          1,
          prefilter = Some("id < 0")).count())
      assertEquals(
        0L,
        LanceQueryPartitionedSearch.search(input.limit(0), options, "vector", 1).count())
      assertThrows(
        classOf[IllegalArgumentException],
        () =>
          LanceQueryPartitionedSearch.search(input, options, "vector", 0))
      assertThrows(
        classOf[IllegalArgumentException],
        () =>
          LanceQueryPartitionedSearch.search(input, options, "id", 1))
      assertThrows(
        classOf[IllegalArgumentException],
        () =>
          LanceQueryPartitionedSearch.search(input, options, "vector", 1, batchSize = 0))
    } finally spark.stop()
  }

  private def writeFixture(uri: String, start: Int, size: Int): Unit = {
    val schema = new Schema(Arrays.asList(
      Field.notNullable("id", new ArrowType.Int(32, true)),
      new Field(
        "vector",
        FieldType.notNullable(new ArrowType.FixedSizeList(2)),
        Collections.singletonList(
          Field.notNullable("item", new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE))))))
    val allocator = new RootAllocator()
    val root = VectorSchemaRoot.create(schema, allocator)
    val reader = new SingleBatchArrowReader(allocator, root)
    try {
      root.allocateNew()
      val ids = root.getVector("id").asInstanceOf[IntVector]
      val vectors = root.getVector("vector").asInstanceOf[FixedSizeListVector]
      val values = vectors.getDataVector.asInstanceOf[Float4Vector]
      for (index <- 0 until size) {
        ids.setSafe(index, start + index)
        vectors.setNotNull(index)
        values.setSafe(2 * index, (start + index).toFloat)
        values.setSafe(2 * index + 1, 1.0f)
      }
      root.setRowCount(size)
      Dataset.write().allocator(allocator).reader(reader).uri(uri)
        .mode(
          if (start == 0) WriteParams.WriteMode.CREATE
          else WriteParams.WriteMode.APPEND).enableStableRowIds(true).execute().close()
    } finally {
      reader.close()
      root.close()
      allocator.close()
    }
  }

}
