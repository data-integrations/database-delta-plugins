/*
 * Copyright © 2026 Cask Data, Inc.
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

package io.cdap.delta.plugin.common;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.util.Strings;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.json.JsonConverterConfig;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;

/**
 * Serializes Debezium offset partition keys using Kafka Connect's {@link JsonConverter} so keys stored by constant
 * offset backing stores match the exact bytes Debezium looks up through {@code OffsetStorageReaderImpl}.
 */
public final class DebeziumOffsetKeys {
  public static final String DEFAULT_TOPIC_PREFIX = "dummy";

  private DebeziumOffsetKeys() {
  }

  /**
   * Returns the configured {@code topic.prefix}, or {@link #DEFAULT_TOPIC_PREFIX} if unset or blank.
   *
   * @param originalConfig the raw worker configuration strings
   * @return the logical server name used in Debezium partition keys
   */
  public static String resolveTopicPrefix(Map<String, String> originalConfig) {
    String topicPrefix = originalConfig.get(CommonConnectorConfig.TOPIC_PREFIX.name());
    return Strings.isNullOrBlank(topicPrefix) ? DEFAULT_TOPIC_PREFIX : topicPrefix;
  }

  /**
   * Serializes a connector offset lookup key in the same format used by Kafka Connect's
   * {@code OffsetStorageReaderImpl}.
   *
   * @param connectorName the replication connector name (namespace)
   * @param partition the Debezium source partition map
   * @param schemasEnable whether to wrap the key in a Kafka Connect schema envelope (true for Debezium 1.x, false
   *                      for Debezium 2.x)
   * @return the serialized offset key bytes
   */
  public static ByteBuffer serialize(String connectorName, Map<String, ?> partition, boolean schemasEnable) {
    try (JsonConverter converter = new JsonConverter()) {
      converter.configure(
        Collections.singletonMap(JsonConverterConfig.SCHEMAS_ENABLE_CONFIG, String.valueOf(schemasEnable)),
        true);
      byte[] serialized = converter.fromConnectData(connectorName, null, Arrays.asList(connectorName, partition));
      return ByteBuffer.wrap(serialized);
    }
  }
}
