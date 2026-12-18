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
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;
import io.cdap.cdap.api.common.Bytes;
import io.debezium.connector.sqlserver.SourceInfo;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.storage.MemoryOffsetBackingStore;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Future;

/**
 * The sql server constant offset store class is used by debezium only to retrieve the offset information.
 * Debezium expects the offset which contains:
 * 1. change_lsn, 2. commit_lsn, 3. snapshot, 4. snapshot_completed.
 */
public class SqlServerConstantOffsetBackingStore extends MemoryOffsetBackingStore {
  private static final Gson GSON = new Gson();
  private static final String SERVER_NAME = "dummy";

  static final String SNAPSHOT_COMPLETED = "snapshot_completed";
  static final String REPLICATION_CONNECTOR_NAME = "replication.connector.name";

  private String connectorName;
  private String configuredDatabase;
  private ByteBuffer configuredV2Key;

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
    String key = "{\"schema\":null,\"payload\":[\"" + replicationConnectorName + "\",{\"server\":\"dummy\"}]}";
    Map<String, Object> offset = new HashMap<>();
    if (!changeStr.isEmpty()) {
      offset.put(SourceInfo.CHANGE_LSN_KEY, changeStr);
    }
    if (!commitStr.isEmpty()) {
      offset.put(SourceInfo.COMMIT_LSN_KEY, commitStr);
    }
    if (!snapshot.isEmpty()) {
      offset.put(SourceInfo.SNAPSHOT_KEY, Boolean.valueOf(snapshot));
    }
    if (!snapshotCompleted.isEmpty()) {
      offset.put(SNAPSHOT_COMPLETED, Boolean.valueOf(snapshotCompleted));
    }

    data.clear();
    connectorName = null;
    configuredDatabase = null;
    configuredV2Key = null;

    // if this is missing and we add an empty map, for some reason, the connector will still consider there is some
    // value about the offset, and thus skip reading some values
    if (offset.isEmpty()) {
      return;
    }
    byte[] offsetBytes = Bytes.toBytes(GSON.toJson(offset));

    data.put(ByteBuffer.wrap(Bytes.toBytes(key)), ByteBuffer.wrap(offsetBytes));
    // Debezium 2.x serializes offset keys without the schema envelope, and the SQL Server partition includes the
    // database name.
    String databaseName = originalConfig.get("database.names");
    String v2Key = "[\"" + replicationConnectorName + "\",{\"server\":\"dummy\",\"database\":\""
      + databaseName + "\"}]";
    ByteBuffer v2KeyBuffer = ByteBuffer.wrap(Bytes.toBytes(v2Key));
    data.put(v2KeyBuffer, ByteBuffer.wrap(offsetBytes));
    connectorName = replicationConnectorName;
    configuredDatabase = databaseName;
    configuredV2Key = v2KeyBuffer;
  }

  @Override
  public Future<Map<ByteBuffer, ByteBuffer>> get(Collection<ByteBuffer> keys) {
    // Debezium 2.x queries sys.databases for canonical casing after configure(), so fall back to a case-insensitive
    // database name match only when the exact key is absent.
    return executor.submit(() -> {
      Map<ByteBuffer, ByteBuffer> result = new HashMap<>();
      for (ByteBuffer key : keys) {
        ByteBuffer value;
        if (data.containsKey(key)) {
          value = data.get(key);
        } else if (configuredV2Key != null && key != null && matchesDatabaseCaseInsensitive(key)) {
          value = data.get(configuredV2Key);
        } else {
          value = null;
        }
        result.put(key, value == null ? null : value.duplicate());
      }
      return result;
    });
  }

  private boolean matchesDatabaseCaseInsensitive(ByteBuffer key) {
    if (connectorName == null || configuredDatabase == null) {
      return false;
    }
    ByteBuffer duplicate = key.duplicate();
    byte[] bytes = new byte[duplicate.remaining()];
    duplicate.get(bytes);
    JsonElement parsed;
    try {
      parsed = JsonParser.parseString(new String(bytes, StandardCharsets.UTF_8));
    } catch (JsonParseException e) {
      return false;
    }
    if (!parsed.isJsonArray()) {
      return false;
    }
    JsonArray array = parsed.getAsJsonArray();
    if (array.size() != 2 || !isJsonString(array.get(0)) || !array.get(1).isJsonObject()) {
      return false;
    }
    if (!connectorName.equals(array.get(0).getAsString())) {
      return false;
    }
    JsonObject partition = array.get(1).getAsJsonObject();
    if (partition.size() != 2 || !isJsonString(partition.get("server")) || !isJsonString(partition.get("database"))) {
      return false;
    }
    return SERVER_NAME.equals(partition.get("server").getAsString())
      && configuredDatabase.equalsIgnoreCase(partition.get("database").getAsString());
  }

  private static boolean isJsonString(JsonElement element) {
    return element != null && element.isJsonPrimitive() && element.getAsJsonPrimitive().isString();
  }
}
