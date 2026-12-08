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

package io.cdap.delta.sqlserver;

import com.microsoft.sqlserver.jdbc.SQLServerDriver;
import io.cdap.delta.plugin.mock.MockContext;
import io.cdap.delta.plugin.mock.MockEventEmitter;
import io.debezium.config.Configuration;
import io.debezium.connector.sqlserver.SourceInfo;
import io.debezium.connector.sqlserver.SqlServerPartition;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.json.JsonConverterConfig;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.storage.OffsetStorageReader;
import org.apache.kafka.connect.storage.OffsetStorageReaderImpl;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Tests for {@link SqlServerConstantOffsetBackingStore}.
 */
public class SqlServerConstantOffsetBackingStoreTest {
  private static final String CONNECTOR_NAME = "delta0";

  @Test
  public void testDefaultTopicPrefixLookup() {
    SqlServerConstantOffsetBackingStore store = createStore("dummy", "mydb", true);
    OffsetStorageReader reader = createReader(store, false);

    Map<String, Object> offset = reader.offset(new SqlServerPartition("dummy", "mydb").getSourcePartition());
    assertOffsetMatches(offset);
  }

  @Test
  public void testCustomTopicPrefixLookup() {
    SqlServerConstantOffsetBackingStore store = createStore("custom-prefix", "sales.prod", true);
    OffsetStorageReader reader = createReader(store, false);

    Map<String, Object> offset = reader.offset(new SqlServerPartition("custom-prefix", "sales.prod")
                                                 .getSourcePartition());
    assertOffsetMatches(offset);
    Assert.assertNull(reader.offset(new SqlServerPartition("dummy", "sales.prod").getSourcePartition()));
  }

  @Test
  public void testDatabaseNameAndTopicPrefixWithSpecialCharacters() {
    String topicPrefix = "prefix\"with\\chars&a=b";
    String dbName = "sales\"prod\\1&x=y.db";
    SqlServerConstantOffsetBackingStore store = createStore(topicPrefix, dbName, true);
    OffsetStorageReader reader = createReader(store, false);

    Map<String, Object> offset = reader.offset(new SqlServerPartition(topicPrefix, dbName).getSourcePartition());
    assertOffsetMatches(offset);
  }

  @Test
  public void testMultipleCommaSeparatedDatabases() {
    SqlServerConstantOffsetBackingStore store = createStore("custom", "db1,db2", true);
    OffsetStorageReader reader = createReader(store, false);

    assertOffsetMatches(reader.offset(new SqlServerPartition("custom", "db1").getSourcePartition()));
    assertOffsetMatches(reader.offset(new SqlServerPartition("custom", "db2").getSourcePartition()));
  }

  @Test
  public void testMissingTopicPrefixFallsBackToDummy() {
    SqlServerConstantOffsetBackingStore store = createStore(null, "mydb", true);
    OffsetStorageReader reader = createReader(store, false);

    assertOffsetMatches(reader.offset(new SqlServerPartition("dummy", "mydb").getSourcePartition()));
  }

  @Test
  public void testEmptyOffsetDoesNotPopulateStore() {
    SqlServerConstantOffsetBackingStore store = createStore("dummy", "mydb", false);
    OffsetStorageReader reader = createReader(store, false);

    Assert.assertNull(reader.offset(new SqlServerPartition("dummy", "mydb").getSourcePartition()));
  }

  @Test
  public void testLegacySchemaEnabledKeyLookup() {
    String topicPrefix = "custom\"prefix\\1";
    SqlServerConstantOffsetBackingStore store = createStore(topicPrefix, "mydb", true);
    OffsetStorageReader reader = createReader(store, true);

    Map<String, Object> offset = reader.offset(Collections.singletonMap("server", topicPrefix));
    assertOffsetMatches(offset);
  }

  @Test
  public void testEventReaderConfigWithTopicPrefixOverrideMatchesDebeziumLookup() {
    String topicPrefix = "custom_prefix";
    String dbName = "sales\"prod\\1";
    MockContext context = new MockContext(SQLServerDriver.class);
    context.getRuntimeArguments().put("source.connector.topic.prefix", topicPrefix);
    SqlServerConfig config = new SqlServerConfig("localhost", 1433, "user", "password", dbName, null, "sqlserver");
    SqlServerEventReader eventReader = new SqlServerEventReader(Collections.emptySet(), config, context,
                                                                new MockEventEmitter(0));
    Map<String, String> state = new HashMap<>();
    state.put(SourceInfo.CHANGE_LSN_KEY, "00000027:00000838:0001");
    state.put(SourceInfo.COMMIT_LSN_KEY, "00000027:00000838:0002");
    state.put(SourceInfo.SNAPSHOT_KEY, "false");
    state.put(SqlServerConstantOffsetBackingStore.SNAPSHOT_COMPLETED, "true");

    Configuration debeziumConf = eventReader.createDebeziumConfig(state, Collections.singleton("dbo.orders"));
    SqlServerConstantOffsetBackingStore store = new SqlServerConstantOffsetBackingStore();
    store.configure(new WorkerConfig(new ConfigDef(), debeziumConf.asMap()));
    store.start();

    String connectorName = debeziumConf.getString(SqlServerConstantOffsetBackingStore.REPLICATION_CONNECTOR_NAME);
    OffsetStorageReader reader = createReader(store, connectorName, false);
    assertOffsetMatches(reader.offset(new SqlServerPartition(topicPrefix, dbName).getSourcePartition()));
  }

  private static SqlServerConstantOffsetBackingStore createStore(String topicPrefix, String databaseNames,
                                                                 boolean includeOffset) {
    Map<String, String> props = new HashMap<>();
    props.put(SqlServerConstantOffsetBackingStore.REPLICATION_CONNECTOR_NAME, CONNECTOR_NAME);
    if (topicPrefix != null) {
      props.put("topic.prefix", topicPrefix);
    }
    if (databaseNames != null) {
      props.put("database.names", databaseNames);
    }
    if (includeOffset) {
      props.put(SourceInfo.CHANGE_LSN_KEY, "00000027:00000838:0001");
      props.put(SourceInfo.COMMIT_LSN_KEY, "00000027:00000838:0002");
      props.put(SourceInfo.SNAPSHOT_KEY, "false");
      props.put(SqlServerConstantOffsetBackingStore.SNAPSHOT_COMPLETED, "true");
    }

    SqlServerConstantOffsetBackingStore store = new SqlServerConstantOffsetBackingStore();
    store.configure(new WorkerConfig(new ConfigDef(), props));
    store.start();
    return store;
  }

  private static OffsetStorageReader createReader(SqlServerConstantOffsetBackingStore store, boolean schemasEnable) {
    return createReader(store, CONNECTOR_NAME, schemasEnable);
  }

  private static OffsetStorageReader createReader(SqlServerConstantOffsetBackingStore store, String connectorName,
                                                  boolean schemasEnable) {
    JsonConverter keyConverter = new JsonConverter();
    keyConverter.configure(
      Collections.singletonMap(JsonConverterConfig.SCHEMAS_ENABLE_CONFIG, String.valueOf(schemasEnable)), true);
    JsonConverter valueConverter = new JsonConverter();
    valueConverter.configure(Collections.singletonMap(JsonConverterConfig.SCHEMAS_ENABLE_CONFIG, "false"), false);
    return new OffsetStorageReaderImpl(store, connectorName, keyConverter, valueConverter);
  }

  private static void assertOffsetMatches(Map<String, Object> offset) {
    Assert.assertNotNull(offset);
    Assert.assertEquals("00000027:00000838:0001", offset.get(SourceInfo.CHANGE_LSN_KEY));
    Assert.assertEquals("00000027:00000838:0002", offset.get(SourceInfo.COMMIT_LSN_KEY));
    Assert.assertEquals(Boolean.FALSE, offset.get(SourceInfo.SNAPSHOT_KEY));
    Assert.assertEquals(Boolean.TRUE, offset.get(SqlServerConstantOffsetBackingStore.SNAPSHOT_COMPLETED));
  }
}
