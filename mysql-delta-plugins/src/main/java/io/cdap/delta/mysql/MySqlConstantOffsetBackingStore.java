/*
 * Copyright © 2019 Cask Data, Inc.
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

package io.cdap.delta.mysql;

import com.google.gson.Gson;
import io.cdap.delta.plugin.common.DebeziumOffsetKeys;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.util.Strings;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.storage.MemoryOffsetBackingStore;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

/**
 * Returns an offset based on a configuration setting and doesn't actually store anything.
 * This is because the Delta app needs to have control over when offsets are stored and not Debezium.
 *
 * OffsetBackingStore is pretty weird... keys are ByteBuffer representations of Strings like:
 * {"schema":null,"payload":["delta",{"server":"dummy"}]}
 *
 * and values will contain following items: 1. file; 2. pos; 3. snapshot; 4. row; 5. event; 6. gtids.
 */
public class MySqlConstantOffsetBackingStore extends MemoryOffsetBackingStore {
  static final String FILE = "file";
  static final String POS = "pos";
  static final String SNAPSHOT = "snapshot";
  static final String ROW = "row";
  static final String EVENT = "event";
  static final String GTID_SET = "gtids";
  static final String REPLICATION_CONNECTOR_NAME = "replication.connector.name";

  private static final Gson GSON = new Gson();

  // Required by Kafka 3.x MemoryOffsetBackingStore. Partitions are not tracked since nothing is stored.
  @Override
  public Set<Map<String, Object>> connectorPartitions(String connectorName) {
    return Collections.emptySet();
  }

  @Override
  public void configure(WorkerConfig config) {
    Map<String, String> originalConfig = config.originalsStrings();
    String fileStr = originalConfig.get(FILE);
    String posStr = originalConfig.get(POS);
    String snapshotStr = originalConfig.get(SNAPSHOT);
    String rowStr = originalConfig.get(ROW);
    String eventStr = originalConfig.get(EVENT);
    String gtidSetStr = originalConfig.get(GTID_SET);
    String replicationConnectorName = originalConfig.get(REPLICATION_CONNECTOR_NAME);
    String serverName = DebeziumOffsetKeys.resolveTopicPrefix(originalConfig);

    Map<String, Object> offset = new HashMap<>();
    if (!Strings.isNullOrEmpty(fileStr)) {
      offset.put(FILE, fileStr);
    }
    if (!Strings.isNullOrEmpty(posStr)) {
      offset.put(POS, Long.valueOf(posStr));
    }
    if (!Strings.isNullOrEmpty(snapshotStr)) {
      offset.put(SNAPSHOT, Boolean.valueOf(snapshotStr));
    }
    if (!Strings.isNullOrEmpty(rowStr)) {
      offset.put(ROW, Long.valueOf(rowStr));
    }
    if (!Strings.isNullOrEmpty(eventStr)) {
      offset.put(EVENT, Long.valueOf(eventStr));
    }
    if (!Strings.isNullOrEmpty(gtidSetStr)) {
      offset.put(GTID_SET, gtidSetStr);
    }

    if (offset.isEmpty()) {
      return;
    }

    byte[] offsetBytes = GSON.toJson(offset).getBytes(StandardCharsets.UTF_8);
    Map<String, String> partition = new MySqlPartition(serverName, null).getSourcePartition();
    data.put(DebeziumOffsetKeys.serialize(replicationConnectorName, partition, true), ByteBuffer.wrap(offsetBytes));
    // Debezium 2.x serializes offset keys without the schema envelope.
    data.put(DebeziumOffsetKeys.serialize(replicationConnectorName, partition, false), ByteBuffer.wrap(offsetBytes));
  }
}
