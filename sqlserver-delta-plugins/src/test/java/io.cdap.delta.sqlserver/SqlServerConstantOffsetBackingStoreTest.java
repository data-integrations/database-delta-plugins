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

import io.debezium.connector.sqlserver.SqlServerPartition;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.storage.OffsetStorageReaderImpl;
import org.junit.Assert;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Tests for {@link SqlServerConstantOffsetBackingStore}.
 */
public class SqlServerConstantOffsetBackingStoreTest {
  private static final String CONNECTOR = "delta1";
  private static final String SERVER = "dummy";
  private static final String CHANGE_LSN = "00000027:000001e8:0003";
  private static final String COMMIT_LSN = "00000027:000001e8:0004";

  @Test
  public void testExactDatabaseCaseMatch() {
    SqlServerConstantOffsetBackingStore store = newStore("SalesDB", true);
    try {
      Map<String, Object> offset = readV2Offset(store, CONNECTOR, SERVER, "SalesDB");
      assertExpectedOffset(offset);
    } finally {
      store.stop();
    }
  }

  @Test
  public void testLowercaseConfigMatchesMixedCasePartition() {
    SqlServerConstantOffsetBackingStore store = newStore("salesdb", true);
    try {
      Map<String, Object> offset = readV2Offset(store, CONNECTOR, SERVER, "SalesDB");
      assertExpectedOffset(offset);
    } finally {
      store.stop();
    }
  }

  @Test
  public void testUppercaseConfigMatchesLowercasePartition() {
    SqlServerConstantOffsetBackingStore store = newStore("SALESDB", true);
    try {
      Map<String, Object> offset = readV2Offset(store, CONNECTOR, SERVER, "salesdb");
      assertExpectedOffset(offset);
    } finally {
      store.stop();
    }
  }

  @Test
  public void testDifferentDatabaseDoesNotMatch() {
    SqlServerConstantOffsetBackingStore store = newStore("salesdb", true);
    try {
      Assert.assertNull(readV2Offset(store, CONNECTOR, SERVER, "otherdb"));
      Assert.assertNull(readV2Offset(store, CONNECTOR, SERVER, "salesdb2"));
      Assert.assertNull(readV2Offset(store, CONNECTOR, SERVER, ""));
    } finally {
      store.stop();
    }
  }

  @Test
  public void testDifferentConnectorOrServerDoesNotMatch() {
    SqlServerConstantOffsetBackingStore store = newStore("salesdb", true);
    try {
      Assert.assertNull(readV2Offset(store, "delta2", SERVER, "SalesDB"));
      Assert.assertNull(readV2Offset(store, CONNECTOR, "other", "SalesDB"));
    } finally {
      store.stop();
    }
  }

  @Test
  public void testEmptyOffsetReturnsNull() {
    SqlServerConstantOffsetBackingStore store = newStore("salesdb", false);
    try {
      Assert.assertNull(readV2Offset(store, CONNECTOR, SERVER, "salesdb"));
      Assert.assertNull(readV2Offset(store, CONNECTOR, SERVER, "SalesDB"));
    } finally {
      store.stop();
    }
  }

  @Test
  public void testLegacyV1KeyStillMatches() {
    SqlServerConstantOffsetBackingStore store = newStore("salesdb", true);
    try {
      JsonConverter keyConverter = new JsonConverter();
      keyConverter.configure(Collections.singletonMap("schemas.enable", "true"), true);
      JsonConverter valueConverter = new JsonConverter();
      valueConverter.configure(Collections.singletonMap("schemas.enable", "false"), false);
      OffsetStorageReaderImpl reader = new OffsetStorageReaderImpl(store, CONNECTOR, keyConverter, valueConverter);
      assertExpectedOffset(reader.offset(Collections.singletonMap("server", SERVER)));
    } finally {
      store.stop();
    }
  }

  @Test
  public void testRepeatedReadsAndMalformedKeysPreserveBuffers() throws Exception {
    SqlServerConstantOffsetBackingStore store = newStore("salesdb", true);
    try {
      ByteBuffer key = ByteBuffer.wrap("[\"delta1\",{\"server\":\"dummy\",\"database\":\"SalesDB\"}]"
                                         .getBytes(StandardCharsets.UTF_8));
      ByteBuffer first = store.get(Collections.singletonList(key)).get().get(key);
      Assert.assertEquals(0, key.position());
      Assert.assertNotNull(first);
      int firstRemaining = first.remaining();
      // Exhaust the returned buffer and verify a subsequent read still yields all bytes.
      first.position(first.limit());
      ByteBuffer second = store.get(Collections.singletonList(key)).get().get(key);
      Assert.assertNotNull(second);
      Assert.assertEquals(firstRemaining, second.remaining());

      ByteBuffer shortKey = ByteBuffer.wrap("[]".getBytes(StandardCharsets.UTF_8));
      Assert.assertNull(store.get(Collections.singletonList(shortKey)).get().get(shortKey));
    } finally {
      store.stop();
    }
  }

  @Test
  public void testReorderedJsonKeysAndEscapedDatabaseMatch() throws Exception {
    SqlServerConstantOffsetBackingStore store = newStore("sales\\db", true);
    try {
      ByteBuffer reorderedAndEscaped = ByteBuffer.wrap(
        "[\"delta1\",{\"database\":\"Sales\\\\DB\",\"server\":\"dummy\"}]".getBytes(StandardCharsets.UTF_8));
      Assert.assertNotNull(store.get(Collections.singletonList(reorderedAndEscaped)).get().get(reorderedAndEscaped));

      ByteBuffer malformed = ByteBuffer.wrap("not-json".getBytes(StandardCharsets.UTF_8));
      Assert.assertNull(store.get(Collections.singletonList(malformed)).get().get(malformed));

      ByteBuffer extraField = ByteBuffer.wrap(
        "[\"delta1\",{\"database\":\"Sales\\\\DB\",\"server\":\"dummy\",\"x\":1}]".getBytes(StandardCharsets.UTF_8));
      Assert.assertNull(store.get(Collections.singletonList(extraField)).get().get(extraField));
    } finally {
      store.stop();
    }
  }

  @Test
  public void testReconfigureEmptyAndSetUpdatesOrTombstones() throws Exception {
    SqlServerConstantOffsetBackingStore store = newStore("salesdb", true);
    try {
      ByteBuffer variantKey = ByteBuffer.wrap(
        "[\"delta1\",{\"server\":\"dummy\",\"database\":\"SalesDB\"}]".getBytes(StandardCharsets.UTF_8));
      // Explicit tombstone on variant key must not resurrect initial offset.
      store.set(Collections.singletonMap(variantKey, null), null).get();
      Assert.assertNull(store.get(Collections.singletonList(variantKey)).get().get(variantKey));

      // Reconfiguring with empty offset clears prior fallback state.
      Map<String, String> emptyProps = new HashMap<>();
      emptyProps.put("change_lsn", "");
      emptyProps.put("commit_lsn", "");
      emptyProps.put("snapshot", "");
      emptyProps.put("snapshot_completed", "");
      emptyProps.put("replication.connector.name", CONNECTOR);
      emptyProps.put("database.names", "salesdb");
      store.configure(new WorkerConfig(new ConfigDef(), emptyProps));
      Assert.assertNull(readV2Offset(store, CONNECTOR, SERVER, "SalesDB"));
    } finally {
      store.stop();
    }
  }

  private static SqlServerConstantOffsetBackingStore newStore(String databaseName, boolean withOffset) {
    Map<String, String> props = new HashMap<>();
    props.put("change_lsn", withOffset ? CHANGE_LSN : "");
    props.put("commit_lsn", withOffset ? COMMIT_LSN : "");
    props.put("snapshot", "");
    props.put("snapshot_completed", withOffset ? "true" : "");
    props.put("replication.connector.name", CONNECTOR);
    props.put("database.names", databaseName);
    WorkerConfig workerConfig = new WorkerConfig(new ConfigDef(), props);
    SqlServerConstantOffsetBackingStore store = new SqlServerConstantOffsetBackingStore();
    store.configure(workerConfig);
    store.start();
    return store;
  }

  private static Map<String, Object> readV2Offset(SqlServerConstantOffsetBackingStore store,
                                                  String connectorName, String serverName, String databaseName) {
    JsonConverter keyConverter = new JsonConverter();
    keyConverter.configure(Collections.singletonMap("schemas.enable", "false"), true);
    JsonConverter valueConverter = new JsonConverter();
    valueConverter.configure(Collections.singletonMap("schemas.enable", "false"), false);
    OffsetStorageReaderImpl reader = new OffsetStorageReaderImpl(store, connectorName, keyConverter, valueConverter);
    return reader.offset(new SqlServerPartition(serverName, databaseName).getSourcePartition());
  }

  private static void assertExpectedOffset(Map<String, Object> offset) {
    Assert.assertNotNull(offset);
    Assert.assertEquals(CHANGE_LSN, offset.get("change_lsn"));
    Assert.assertEquals(COMMIT_LSN, offset.get("commit_lsn"));
    Assert.assertEquals(Boolean.TRUE, offset.get("snapshot_completed"));
  }
}
