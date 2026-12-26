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
package org.lance.spark.search;

import org.lance.spark.LanceConstant;

import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.SupportsPushDownRequiredColumns;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.util.ArrayList;
import java.util.List;

public class LanceDistributedSearchScanBuilder implements SupportsPushDownRequiredColumns {
  private final StructType schema;
  private final LanceSearchQuery query;
  private StructType projection;

  public LanceDistributedSearchScanBuilder(StructType schema, LanceSearchQuery query) {
    this.schema = schema;
    this.query = query;
    this.projection = schema;
  }

  @Override
  public void pruneColumns(StructType requiredSchema) {
    // Both the scanner and takeRows request whole top-level fields, including nested structs.
    // Preserve their physical child order when Spark requests only part of a struct.
    StructField[] fields = new StructField[requiredSchema.size()];
    String[] names = requiredSchema.fieldNames();
    for (int i = 0; i < fields.length; i++) {
      fields[i] = schema.apply(names[i]);
    }
    projection = new StructType(fields);
  }

  @Override
  public Scan build() {
    if (schema.equals(projection)) {
      return new LanceDistributedSearchScan(schema, query);
    }
    // Spark keeps _distance and _rowid for the global merge. The scanner returns row IDs
    // through withRowId, while a projection of just _distance avoids reading any payload.
    List<String> columns = new ArrayList<>();
    for (String name : projection.fieldNames()) {
      if (!LanceConstant.ROW_ID.equals(name)) {
        columns.add(name);
      }
    }
    return new LanceDistributedSearchScan(
        projection, query.toBuilder().outputColumns(columns).build());
  }
}
