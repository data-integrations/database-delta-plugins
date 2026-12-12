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

package io.cdap.delta.mysql;

import com.mysql.jdbc.Driver;
import io.cdap.delta.plugin.mock.MockContext;
import io.cdap.delta.plugin.mock.MockEventEmitter;
import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlPartition;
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
 * Tests for {@link MySqlConstantOffsetBackingStore}.
 */
public class MySqlConstantOffsetBackingStoreTest {
  private static final String CONNECTOR_NAME = "delta0";

  @Test
  public void testDefaultTopicPrefixLookup() {
    MySqlConstantOffsetBackingStore store = createStore("dummy", true);
    OffsetStorageReader reader = createReader(store, false);

    Map<String, Object> offset = reader.offset(new MySqlPartition("dummy", "mydb").getSourcePartition());
    assertOffsetMatches(offset);
  }

  @Test
  public void testCustomTopicPrefixLookup() {
    MySqlConstantOffsetBackingStore store = createStore("custom-prefix", true);
    OffsetStorageReader reader = createReader(store, false);

    Map<String, Object> offset = reader.offset(new MySqlPartition("custom-prefix", "mydb").getSourcePartition());
    assertOffsetMatches(offset);
    Assert.assertNull(reader.offset(new MySqlPartition("dummy", "mydb").getSourcePartition()));
  }

  @Test
  public void testTopicPrefixWithSpecialCharacters() {
    String topicPrefix = "prefix\"with\\chars&a=b";
    MySqlConstantOffsetBackingStore store = createStore(topicPrefix, true);
    OffsetStorageReader reader = createReader(store, false);

    Map<String, Object> offset = reader.offset(new MySqlPartition(topicPrefix, "mydb").getSourcePartition());
    assertOffsetMatches(offset);
  }

  @Test
  public void testMissingTopicPrefixFallsBackToDummy() {
    MySqlConstantOffsetBackingStore store = createStore(null, true);
    OffsetStorageReader reader = createReader(store, false);

    Map<String, Object> offset = reader.offset(new MySqlPartition("dummy", "mydb").getSourcePartition());
    assertOffsetMatches(offset);
  }

  @Test
  public void testEmptyOffsetDoesNotPopulateStore() {
    MySqlConstantOffsetBackingStore store = createStore("dummy", false);
    OffsetStorageReader reader = createReader(store, false);

    Assert.assertNull(reader.offset(new MySqlPartition("dummy", "mydb").getSourcePartition()));
  }

  @Test
  public void testBlankTopicPrefixFallsBackToDummy() {
    MySqlConstantOffsetBackingStore store = createStore("   ", true);
    OffsetStorageReader reader = createReader(store, false);

    Map<String, Object> offset = reader.offset(new MySqlPartition("dummy", "mydb").getSourcePartition());
    assertOffsetMatches(offset);
  }

  @Test
  public void testLegacySchemaEnabledKeyLookup() {
    String topicPrefix = "custom\"prefix\\1";
    MySqlConstantOffsetBackingStore store = createStore(topicPrefix, true);
    OffsetStorageReader reader = createReader(store, true);

    Map<String, Object> offset = reader.offset(new MySqlPartition(topicPrefix, "mydb").getSourcePartition());
    assertOffsetMatches(offset);
  }

  @Test
  public void testEventReaderConfigWithTopicPrefixOverrideMatchesDebeziumLookup() {
    String topicPrefix = "custom_prefix";
    MockContext context = new MockContext(Driver.class);
    context.getRuntimeArguments().put("source.connector.topic.prefix", topicPrefix);
    MySqlConfig config = new MySqlConfig("localhost", 3306, "user", "password", 1, "mydb", null);
    MySqlEventReader eventReader = new MySqlEventReader(Collections.emptySet(), config, context,
                                                        new MockEventEmitter(0));
    Map<String, String> state = new HashMap<>();
    state.put(MySqlConstantOffsetBackingStore.FILE, "mysql-bin.000003");
    state.put(MySqlConstantOffsetBackingStore.POS, "154");
    state.put(MySqlConstantOffsetBackingStore.SNAPSHOT, "false");
    state.put(MySqlConstantOffsetBackingStore.ROW, "2");
    state.put(MySqlConstantOffsetBackingStore.EVENT, "5");
    state.put(MySqlConstantOffsetBackingStore.GTID_SET, "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5");

    Configuration debeziumConf = eventReader.createDebeziumConfig(state, Collections.singleton("mydb.orders"));
    MySqlConstantOffsetBackingStore store = new MySqlConstantOffsetBackingStore();
    store.configure(new WorkerConfig(new ConfigDef(), debeziumConf.asMap()));
    store.start();

    String connectorName = debeziumConf.getString(MySqlConstantOffsetBackingStore.REPLICATION_CONNECTOR_NAME);
    OffsetStorageReader reader = createReader(store, connectorName, false);
    assertOffsetMatches(reader.offset(new MySqlPartition(topicPrefix, "mydb").getSourcePartition()));
  }

  private static MySqlConstantOffsetBackingStore createStore(String topicPrefix, boolean includeOffset) {
    Map<String, String> props = new HashMap<>();
    props.put(MySqlConstantOffsetBackingStore.REPLICATION_CONNECTOR_NAME, CONNECTOR_NAME);
    if (topicPrefix != null) {
      props.put("topic.prefix", topicPrefix);
    }
    if (includeOffset) {
      props.put(MySqlConstantOffsetBackingStore.FILE, "mysql-bin.000003");
      props.put(MySqlConstantOffsetBackingStore.POS, "154");
      props.put(MySqlConstantOffsetBackingStore.SNAPSHOT, "false");
      props.put(MySqlConstantOffsetBackingStore.ROW, "2");
      props.put(MySqlConstantOffsetBackingStore.EVENT, "5");
      props.put(MySqlConstantOffsetBackingStore.GTID_SET, "3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5");
    }

    MySqlConstantOffsetBackingStore store = new MySqlConstantOffsetBackingStore();
    store.configure(new WorkerConfig(new ConfigDef(), props));
    store.start();
    return store;
  }

  private static OffsetStorageReader createReader(MySqlConstantOffsetBackingStore store, boolean schemasEnable) {
    return createReader(store, CONNECTOR_NAME, schemasEnable);
  }

  private static OffsetStorageReader createReader(MySqlConstantOffsetBackingStore store, String connectorName,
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
    Assert.assertEquals("mysql-bin.000003", offset.get(MySqlConstantOffsetBackingStore.FILE));
    Assert.assertEquals(154L, offset.get(MySqlConstantOffsetBackingStore.POS));
    Assert.assertEquals(Boolean.FALSE, offset.get(MySqlConstantOffsetBackingStore.SNAPSHOT));
    Assert.assertEquals(2L, offset.get(MySqlConstantOffsetBackingStore.ROW));
    Assert.assertEquals(5L, offset.get(MySqlConstantOffsetBackingStore.EVENT));
    Assert.assertEquals("3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5",
                        offset.get(MySqlConstantOffsetBackingStore.GTID_SET));
  }
}
