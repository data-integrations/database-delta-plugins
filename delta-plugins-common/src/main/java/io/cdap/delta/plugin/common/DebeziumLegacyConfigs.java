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

import com.google.common.collect.ImmutableMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * Translates Debezium 1.x connector config keys that were removed in Debezium 2.x to their 2.x names, so that
 * connector configs supplied by users through runtime arguments keep working after the Debezium upgrade.
 */
public final class DebeziumLegacyConfigs {
  private static final Logger LOG = LoggerFactory.getLogger(DebeziumLegacyConfigs.class);
  private static final String DATABASE_HISTORY_PREFIX = "database.history.";
  private static final String SCHEMA_HISTORY_PREFIX = "schema.history.internal.";
  private static final String DATABASE_HISTORY_MONITORED_DDL = "database.history.store.only.monitored.tables.ddl";
  private static final String DATABASE_HISTORY_CAPTURED_DDL = "database.history.store.only.captured.tables.ddl";

  /**
   * Debezium 1.x keys that have no alias in Debezium 2.x, mapped to the 2.x keys. 'database.history' and keys
   * starting with 'database.history.' that are not in this map are renamed to 'schema.history.internal' /
   * 'schema.history.internal.*'.
   * 'table.whitelist' is not mapped here because it behaved differently per connector in Debezium 1.x: the MySQL
   * reader set 'table.include.list', which took precedence, so a user 'table.whitelist' was ignored; the SQL Server
   * reader set 'table.whitelist' itself, so a user value replaced it. Readers pass connector specific keys to
   * {@link #translate(Map, Map)}. 'table.blacklist' is not mapped because the connectors always set
   * 'table.include.list', and Debezium does not allow both. 'database.server.name' is not mapped because the offset
   * stores depend on the default topic prefix.
   */
  private static final Map<String, String> LEGACY_KEYS = ImmutableMap.<String, String>builder()
    .put("column.whitelist", "column.include.list")
    .put("column.blacklist", "column.exclude.list")
    .put("database.history", "schema.history.internal")
    .put(DATABASE_HISTORY_MONITORED_DDL, "schema.history.internal.store.only.captured.tables.ddl")
    .build();

  private DebeziumLegacyConfigs() {
  }

  /**
   * Returns a new map that contains the given connector configs plus the Debezium 2.x key for every Debezium 1.x
   * key in it. If both a 1.x key and its 2.x key are given, the 2.x key keeps its own value.
   *
   * @param configs the connector configs supplied by the user
   * @return a new map with the translated configs
   */
  public static Map<String, String> translate(Map<String, String> configs) {
    return translate(configs, Collections.emptyMap());
  }

  /**
   * Same as {@link #translate(Map)}, with additional connector specific Debezium 1.x keys mapped to 2.x keys.
   *
   * @param configs the connector configs supplied by the user
   * @param connectorLegacyKeys connector specific Debezium 1.x keys, mapped to their Debezium 2.x keys
   * @return a new map with the translated configs
   */
  public static Map<String, String> translate(Map<String, String> configs, Map<String, String> connectorLegacyKeys) {
    Map<String, String> result = new HashMap<>(configs);
    for (Map.Entry<String, String> entry : configs.entrySet()) {
      String newKey = connectorLegacyKeys.containsKey(entry.getKey())
        ? connectorLegacyKeys.get(entry.getKey()) : getNewKey(entry.getKey());
      if (newKey == null) {
        continue;
      }
      if (DATABASE_HISTORY_MONITORED_DDL.equals(entry.getKey())
        && configs.containsKey(DATABASE_HISTORY_CAPTURED_DDL)) {
        LOG.warn("Ignoring connector config '{}' because '{}' is also set",
                 entry.getKey(), DATABASE_HISTORY_CAPTURED_DDL);
        continue;
      }
      if (configs.containsKey(newKey)) {
        LOG.warn("Ignoring connector config '{}' because '{}' is also set", entry.getKey(), newKey);
        continue;
      }
      LOG.info("Using connector config '{}' as '{}', which replaces it in Debezium 2.x", entry.getKey(), newKey);
      result.put(newKey, entry.getValue());
    }
    return result;
  }

  @Nullable
  private static String getNewKey(String key) {
    String newKey = LEGACY_KEYS.get(key);
    if (newKey != null) {
      return newKey;
    }
    if (key.startsWith(DATABASE_HISTORY_PREFIX)) {
      return SCHEMA_HISTORY_PREFIX + key.substring(DATABASE_HISTORY_PREFIX.length());
    }
    return null;
  }
}
