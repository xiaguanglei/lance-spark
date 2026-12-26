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

import org.apache.arrow.vector.ipc.ArrowReader
import org.apache.arrow.vector.types.FloatingPointPrecision
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.types.{FloatType, LongType, StructType}
import org.apache.spark.sql.vectorized.{ColumnarBatch, ColumnVector}
import org.lance.Dataset
import org.lance.index.DistanceType
import org.lance.index.vector.IvfPartitionAssignments
import org.lance.spark.LanceConstant
import org.lance.spark.vectorized.LanceArrowColumnVector

import java.util.UUID

import scala.collection.JavaConverters._

/** Keep the native centroid distances paired with their partition IDs across serialization. */
final private[search] class IvfProbe(
    val version: Long,
    val partitions: Array[Int],
    val distances: Array[Float]) extends Serializable

private[search] object IvfProbe {
  def supports(dataset: Dataset, query: LanceSearchQuery): Boolean = {
    if (query.getNprobes == null || query.getNprobes <= 1 ||
      query.getFilter != null || query.getRefineFactor != null || query.getEf != null ||
      query.getVectorColumn.contains(".")) return false
    val field = dataset.getSchema.findField(query.getVectorColumn)
    field != null && field.getType.isInstanceOf[ArrowType.FixedSizeList] &&
    field.getChildren.get(0).getType == new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE)
  }

  def plan(
      dataset: Dataset,
      schema: StructType,
      query: LanceSearchQuery,
      segment: UUID,
      maxTasks: Int): Array[LanceDistributedSearchInputPartition] = {
    val keys = Array(LanceDistributedSearchColumnarPartitionReader.toFloatArray(query.getVector))
    val plan =
      dataset.planVectorIndexPartitions(query.getVectorColumn, segment, keys, query.getNprobes)
    val ids = plan.getPartitionIds()(0)
    val distances = plan.getCentroidDistances()(0)
    if (ids.length <= 1) {
      return Array(LanceDistributedSearchInputPartition.forIndexSegment(schema, query, segment))
    }
    // Each task contributes its own top k to the existing global distance/row-id merge.
    val tasks = math.min(maxTasks, ids.length)
    Array.tabulate(tasks) { task =>
      val from = (task.toLong * ids.length / tasks).toInt
      val until = ((task + 1L) * ids.length / tasks).toInt
      val probe =
        new IvfProbe(plan.getVersion, ids.slice(from, until), distances.slice(from, until))
      LanceDistributedSearchInputPartition.forIndexSegment(schema, query, segment, probe)
    }
  }
}

/** Read one slice of an IVF_FLAT segment, then fetch only the requested payload by logical ID. */
final private[search] class IvfProbeReader(
    dataset: Dataset,
    partition: LanceDistributedSearchInputPartition) extends AutoCloseable {
  private val probe = partition.getProbe
  private val query = partition.getQuery
  private val assignments = new IvfPartitionAssignments(
    probe.version,
    partition.getIndexSegments.get(0),
    Array(probe.partitions),
    Array(probe.distances))
  private val candidates = dataset.searchVectorIndexPartitions(
    query.getVectorColumn,
    Array(LanceDistributedSearchColumnarPartitionReader.toFloatArray(query.getVector)),
    assignments,
    query.getK)
  require(
    candidates.getMetric == DistanceType.L2 && candidates.getDistanceScale == 1.0f,
    "Expected unscaled IVF_FLAT L2 distances")
  private val ids = candidates.getRowIds()(0)
  private val scores = candidates.getDistances()(0)
  private val schema = partition.getSchema
  private val payload =
    schema.fieldNames.filterNot(n => n == "_distance" || n == LanceConstant.ROW_ID)
  private var reader: ArrowReader = _
  private var offset = 0

  def nextBatch(): ColumnarBatch = {
    close()
    if (offset == ids.length) return null
    // takeRows materializes its projection as a single IPC buffer. Bound the number of rows.
    val count = math.min(1024, ids.length - offset)
    if (payload.nonEmpty) {
      val rows = ids.iterator.slice(offset, offset + count).map(Long.box).toList
      reader = dataset.takeRows(rows.asJava, payload.toList.asJava)
      require(
        reader.loadNextBatch() && reader.getVectorSchemaRoot.getRowCount == count,
        "IVF candidates must resolve to the same rows on the pinned snapshot")
    }
    val columns: Array[ColumnVector] = schema.fieldNames.map {
      case LanceConstant.ROW_ID =>
        val vector = new OnHeapColumnVector(count, LongType)
        vector.putLongs(0, count, ids, offset)
        vector
      case "_distance" =>
        val vector = new OnHeapColumnVector(count, FloatType)
        vector.putFloats(0, count, scores, offset)
        vector
      case name =>
        new LanceArrowColumnVector(reader.getVectorSchemaRoot.getVector(name), false)
    }
    offset += count
    new ColumnarBatch(columns, count)
  }

  override def close(): Unit = {
    if (reader != null) {
      reader.close()
      reader = null
    }
  }
}
