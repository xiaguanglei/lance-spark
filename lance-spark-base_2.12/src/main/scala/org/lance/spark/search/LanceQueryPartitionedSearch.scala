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

import org.apache.arrow.vector.{Float4Vector, IntVector, UInt8Vector}
import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.spark.TaskContext
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.{ArrayType, FloatType, LongType}
import org.lance.Dataset
import org.lance.index.DistanceType
import org.lance.ipc.{LanceScanner, Query, ScanOptions}
import org.lance.spark.{LanceConstant, LanceSparkReadOptions}
import org.lance.spark.utils.Utils

import java.lang.{Float => JavaFloat}
import java.util.Collections

import scala.collection.JavaConverters._

/** Run a batch of nearest-neighbor queries per Spark task against the same Lance snapshot. */
object LanceQueryPartitionedSearch extends Serializable {
  private val TargetBatchBytes = 32L * 1024 * 1024

  /**
   * Search a direct-path dataset for each (queryId: long, vector: array<float>) input row.
   * The caller controls parallelism with the input partitions. Use unique query IDs to
   * distinguish the results. Each match carries a logical row ID, distance and one-based rank.
   * A prefilter, if supplied, is a Lance predicate applied before neighbor selection.
   */
  def search(
      queries: DataFrame,
      readOptions: LanceSparkReadOptions,
      column: String,
      k: Int,
      batchSize: Int = 128,
      nprobes: Option[Int] = None,
      metric: Option[DistanceType] = None,
      prefilter: Option[String] = None): DataFrame = {
    require(k > 0 && batchSize > 0, "k and batchSize must be positive")
    require(nprobes.forall(_ > 0), "nprobes must be positive")
    require(
      metric.forall(m =>
        m == DistanceType.L2 || m == DistanceType.Cosine ||
          m == DistanceType.Dot),
      "expected L2, Cosine or Dot for float vectors")
    require(prefilter.forall(p => p != null && p.trim.nonEmpty), "prefilter must not be blank")
    require(
      readOptions.getNamespace == null && readOptions.getTableId == null,
      "query-partitioned search requires direct dataset read options")
    val input = queries.select("queryId", "vector")
    val floatArray = input.schema(1).dataType match {
      case ArrayType(FloatType, _) => true
      case _ => false
    }
    require(
      input.schema(0).dataType == LongType && floatArray,
      "expected queryId: long and vector: array<float>")

    val target = Utils.openDatasetBuilder(readOptions).build()
    val (options, dimension) =
      try {
        val schema = target.getSchema
        require(
          !schema.getFields.asScala.exists(_.getName == "query_index"),
          "query_index is reserved for batch search")
        val field = schema.findField(column)
        require(
          field.getType.isInstanceOf[ArrowType.FixedSizeList] &&
            field.getChildren.get(0).getType == new ArrowType.FloatingPoint(
              FloatingPointPrecision.SINGLE),
          s"expected a fixed-size float vector column: $column")
        (
          readOptions.withRef(Utils.pinOpenedRef(target, readOptions.getRef)),
          field.getType.asInstanceOf[ArrowType.FixedSizeList].getListSize)
      } finally {
        target.close()
      }

    // Allow a single large query. Limit the number of buffered keys and candidate triples.
    val perQuery = 4L * dimension + 16L * k
    val limit = math.min(batchSize, math.max(1L, TargetBatchBytes / perQuery).toInt)
    val results = input.rdd.mapPartitions { rows =>
      if (!rows.hasNext) Iterator.empty
      else {
        val dataset = Utils.openDatasetBuilder(options).build()
        val hits = new PartitionHits(dataset)
        TaskContext.get().addTaskCompletionListener[Unit] { _ =>
          try hits.close()
          finally dataset.close()
        }
        rows.map { row =>
          require(!row.anyNull, "queryId and vector must be non-null")
          val id = row.getLong(0)
          val values = row.getSeq[JavaFloat](1)
          require(values.size == dimension, s"query $id must have dimension $dimension")
          val vector = values.iterator.map { value =>
            require(value != null, s"query $id contains a null vector element")
            value.floatValue()
          }.toArray
          (id, vector)
        }.grouped(limit).flatMap { batch =>
          val query = new Query.Builder().setColumn(column).setK(k)
            .setKeys(batch.iterator.map(_._2).toArray)
          nprobes.foreach(query.setNprobes)
          metric.foreach(query.setDistanceType)
          val scan = new ScanOptions.Builder().nearest(query.build())
            .columns(Collections.singletonList("_distance")).withRowId(true)
          prefilter.foreach(predicate => scan.filter(predicate).prefilter(true))
          hits.read(scan.build(), batch.iterator.map(_._1).toArray)
        }
      }
    }
    val spark = queries.sparkSession
    import spark.implicits._
    spark.createDataset(results).toDF("queryId", "rowId", "distance", "rank")
  }

  // Keep one task completion listener even when a partition contains many batches. A downstream
  // limit may stop consuming an Arrow batch before the next scanner is opened.
  final private class PartitionHits(dataset: Dataset) extends AutoCloseable {
    private var scanner: LanceScanner = _
    private var reader: ArrowReader = _

    def read(options: ScanOptions, queryIds: Array[Long]): Iterator[(Long, Long, Float, Int)] = {
      close()
      scanner = dataset.newScan(options)
      reader = scanner.scanBatches()
      val ranks = new Array[Int](queryIds.length)
      Iterator.continually(reader.loadNextBatch()).takeWhile(loaded => loaded).flatMap { _ =>
        val root = reader.getVectorSchemaRoot
        val indices = root.getVector("query_index").asInstanceOf[IntVector]
        val ids = root.getVector(LanceConstant.ROW_ID).asInstanceOf[UInt8Vector]
        val distances = root.getVector("_distance").asInstanceOf[Float4Vector]
        (0 until root.getRowCount).iterator.map { i =>
          val index = indices.get(i)
          ranks(index) += 1
          (queryIds(index), ids.get(i), distances.get(i), ranks(index))
        }
      }
    }

    override def close(): Unit = {
      val currentReader = reader
      val currentScanner = scanner
      reader = null
      scanner = null
      try {
        if (currentReader != null) currentReader.close()
      } finally {
        if (currentScanner != null) currentScanner.close()
      }
    }
  }
}
