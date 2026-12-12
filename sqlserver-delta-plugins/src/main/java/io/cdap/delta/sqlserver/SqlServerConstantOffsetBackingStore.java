/*
 * Copyright © 2020 Cask Data, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package io.cdap.delta.sqlserver;

import com.google.gson.Gson;
import io.cdap.cdap.api.common.Bytes;
import io.cdap.delta.plugin.common.DebeziumOffsetKeys;
import io.debezium.connector.sqlserver.SourceInfo;
import io.debezium.connector.sqlserver.SqlServerConnectorConfig;
import io.debezium.connector.sqlserver.SqlServerPartition;
import io.debezium.util.Collect;
import io.debezium.util.Strings;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.storage.MemoryOffsetBackingStore;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * The sql server constant offset store class is used by debezium only to retrieve the offset information.
 * Debezium expects the offset which contains:
 * 1. change_lsn, 2. commit_lsn, 3. snapshot, 4. snapshot_completed.
 */
public class SqlServerConstantOffsetBackingStore extends MemoryOffsetBackingStore {
  private static final Gson GSON = new Gson();

  static final String SNAPSHOT_COMPLETED = "snapshot_completed";
  static final String REPLICATION_CONNECTOR_NAME = "replication.connector.name";

  // Required by Kafka 3.x MemoryOffsetBackingStore. Partitions are not tracked since nothing is stored.
  @Override
  public Set<Map<String, Object>> connectorPartitions(String connectorName) {
    return Collections.emptySet();
  }

  @Override
  public void configure(WorkerConfig config) {
    // the custom config will be in original configs, config.getString() will throw ConfigException saying this is
    // an unknown config
    Map<String, String> originalConfig = config.originalsStrings();
    String changeStr = originalConfig.get(SourceInfo.CHANGE_LSN_KEY);
    String commitStr = originalConfig.get(SourceInfo.COMMIT_LSN_KEY);
    String snapshot = originalConfig.get(SourceInfo.SNAPSHOT_KEY);
    String snapshotCompleted = originalConfig.get(SNAPSHOT_COMPLETED);
    String replicationConnectorName = originalConfig.get(REPLICATION_CONNECTOR_NAME);
    String serverName = DebeziumOffsetKeys.resolveTopicPrefix(originalConfig);
    Map<String, Object> offset = new HashMap<>();
    if (!Strings.isNullOrEmpty(changeStr)) {
      offset.put(SourceInfo.CHANGE_LSN_KEY, changeStr);
    }
    if (!Strings.isNullOrEmpty(commitStr)) {
      offset.put(SourceInfo.COMMIT_LSN_KEY, commitStr);
    }
    if (!Strings.isNullOrEmpty(snapshot)) {
      offset.put(SourceInfo.SNAPSHOT_KEY, Boolean.valueOf(snapshot));
    }
    if (!Strings.isNullOrEmpty(snapshotCompleted)) {
      offset.put(SNAPSHOT_COMPLETED, Boolean.valueOf(snapshotCompleted));
    }

    // if this is missing and we add an empty map, for some reason, the connector will still consider there is some
    // value about the offset, and thus skip reading some values
    if (offset.isEmpty()) {
      return;
    }
    byte[] offsetBytes = Bytes.toBytes(GSON.toJson(offset));

    Map<String, String> legacyPartition = Collect.hashMapOf("server", serverName);
    data.put(DebeziumOffsetKeys.serialize(replicationConnectorName, legacyPartition, true),
             ByteBuffer.wrap(offsetBytes));
    // Debezium 2.x serializes offset keys without the schema envelope, and each SQL Server partition includes the
    // database name from database.names (comma-separated, matching SqlServerConnectorConfig).
    String databaseNames = originalConfig.get(SqlServerConnectorConfig.DATABASE_NAMES.name());
    if (databaseNames != null) {
      for (String databaseName : databaseNames.split(",")) {
        Map<String, String> v2Partition = new SqlServerPartition(serverName, databaseName).getSourcePartition();
        data.put(DebeziumOffsetKeys.serialize(replicationConnectorName, v2Partition, false),
                 ByteBuffer.wrap(offsetBytes));
      }
    }
  }
}
