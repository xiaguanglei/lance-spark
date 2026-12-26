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

import org.lance.spark.LanceRef;
import org.lance.spark.LanceSparkReadOptions;

import org.apache.spark.SparkContext;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.storage.BlockManagerId;
import org.apache.spark.util.AccumulatorV2;
import scala.Option;

import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.WeakHashMap;

/** Driver-side placement history for indexed units that finished a distributed search. */
final class DistributedSearchCacheAffinity {
  private static final Map<SparkContext, Owners> APPLICATIONS = new WeakHashMap<>();
  private static final int MAX_OWNERS = 4096;

  private DistributedSearchCacheAffinity() {}

  static SparkContext activeContext() {
    Option<SparkSession> session = SparkSession.getActiveSession();
    if (session.isEmpty() || session.get().sparkContext().isStopped()) {
      session = SparkSession.getDefaultSession();
    }
    if (session.isEmpty() || session.get().sparkContext().isStopped()) {
      return null;
    }
    return session.get().sparkContext();
  }

  static synchronized Owners owners(SparkContext context) {
    return APPLICATIONS.computeIfAbsent(
        context,
        application -> {
          Owners owners = new Owners();
          application.register(owners);
          return owners;
        });
  }

  static final class Key implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String uri;
    private final LanceRef ref;
    private final String catalog;
    private final String cacheBackend;
    private final UUID segment;

    Key(LanceSparkReadOptions options, UUID segment) {
      this.uri = options.getDatasetUri();
      this.ref = options.getRef();
      this.catalog = options.getCatalogName();
      this.cacheBackend = options.getIndexCacheBackend();
      this.segment = segment;
    }

    @Override
    public boolean equals(Object other) {
      if (!(other instanceof Key)) {
        return false;
      }
      Key key = (Key) other;
      return Objects.equals(uri, key.uri)
          && Objects.equals(ref, key.ref)
          && Objects.equals(catalog, key.catalog)
          && Objects.equals(cacheBackend, key.cacheBackend)
          && segment.equals(key.segment);
    }

    @Override
    public int hashCode() {
      return Objects.hash(uri, ref, catalog, cacheBackend, segment);
    }
  }

  static final class Owners
      extends AccumulatorV2<Map.Entry<Key, BlockManagerId>, Map<Key, BlockManagerId>> {
    private static final long serialVersionUID = 1L;

    private final Map<Key, BlockManagerId> locations = new LinkedHashMap<>();

    @Override
    public synchronized boolean isZero() {
      return locations.isEmpty();
    }

    @Override
    public synchronized Owners copy() {
      Owners copy = new Owners();
      copy.locations.putAll(locations);
      return copy;
    }

    @Override
    public synchronized void reset() {
      locations.clear();
    }

    @Override
    public synchronized void add(Map.Entry<Key, BlockManagerId> update) {
      Key key = update.getKey();
      locations.remove(key);
      if (locations.size() >= MAX_OWNERS) {
        locations.remove(locations.keySet().iterator().next());
      }
      locations.put(key, update.getValue());
    }

    @Override
    public void merge(
        AccumulatorV2<Map.Entry<Key, BlockManagerId>, Map<Key, BlockManagerId>> other) {
      other.value().entrySet().forEach(this::add);
    }

    @Override
    public synchronized Map<Key, BlockManagerId> value() {
      return new LinkedHashMap<>(locations);
    }
  }
}
