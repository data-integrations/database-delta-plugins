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
import io.debezium.connector.mysql.MySqlConnection;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.relational.Tables;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Tests for the Debezium configuration created by {@link MySqlEventReader}.
 */
public class MySqlEventReaderTest {
  private static final String DATABASE = "mydb";
  private static final String TABLE_ID = DATABASE + ".orders";

  @Test
  public void testDefaultConfig() {
    Configuration conf = createConfig(Collections.emptyMap());

    Assert.assertEquals(TABLE_ID, conf.getString("table.include.list"));
    Assert.assertEquals("true", conf.getString("schema.history.internal.store.only.captured.tables.ddl"));
    Assert.assertNull(conf.getString("column.include.list"));
    Assert.assertNull(conf.getString("column.exclude.list"));
  }

  @Test
  public void testSslIsDisabledByDefault() {
    Configuration conf = createConfig(Collections.emptyMap());

    Assert.assertEquals(MySqlConnectorConfig.SecureConnectionMode.DISABLED, new MySqlConnectorConfig(conf).sslMode());
  }

  @Test
  public void testSslModeCanBeOverridden() {
    Configuration conf = createConfig(Collections.singletonMap("database.ssl.mode", "preferred"));

    Assert.assertEquals(MySqlConnectorConfig.SecureConnectionMode.PREFERRED, new MySqlConnectorConfig(conf).sslMode());
  }

  @Test
  public void testColumnBlacklistExcludesColumn() {
    Configuration conf = createConfig(Collections.singletonMap("column.blacklist", TABLE_ID + ".secret_col"));

    Assert.assertEquals(TABLE_ID + ".secret_col", conf.getString("column.exclude.list"));
    Tables.ColumnNameFilter columnFilter = new MySqlConnectorConfig(conf).getColumnFilter();
    Assert.assertFalse(columnFilter.matches(DATABASE, null, "orders", "secret_col"));
    Assert.assertTrue(columnFilter.matches(DATABASE, null, "orders", "id"));
  }

  @Test
  public void testColumnWhitelistIncludesOnlyListedColumns() {
    Configuration conf = createConfig(Collections.singletonMap("column.whitelist", TABLE_ID + ".id"));

    Assert.assertEquals(TABLE_ID + ".id", conf.getString("column.include.list"));
    Tables.ColumnNameFilter columnFilter = new MySqlConnectorConfig(conf).getColumnFilter();
    Assert.assertTrue(columnFilter.matches(DATABASE, null, "orders", "id"));
    Assert.assertFalse(columnFilter.matches(DATABASE, null, "orders", "secret_col"));
  }

  @Test
  public void testTableWhitelistDoesNotReplaceTableIncludeList() {
    // With Debezium 1.x the table.include.list set by the reader took precedence over a user table.whitelist.
    Configuration conf = createConfig(Collections.singletonMap("table.whitelist", DATABASE + ".customers"));

    Assert.assertEquals(TABLE_ID, conf.getString("table.include.list"));
  }

  @Test
  public void testStoreOnlyMonitoredTablesDdl() {
    Configuration conf = createConfig(
      Collections.singletonMap("database.history.store.only.monitored.tables.ddl", "false"));

    Assert.assertEquals("false", conf.getString("schema.history.internal.store.only.captured.tables.ddl"));
  }

  @Test
  public void testNewKeyWinsOverLegacyKey() {
    Map<String, String> overrides = new HashMap<>();
    overrides.put("column.blacklist", TABLE_ID + ".legacy_col");
    overrides.put("column.exclude.list", TABLE_ID + ".secret_col");

    Configuration conf = createConfig(overrides);

    Assert.assertEquals(TABLE_ID + ".secret_col", conf.getString("column.exclude.list"));
  }

  @Test
  public void testConnectionTimeZoneDefaultsToUtc() {
    Configuration conf = createConfig(Collections.emptyMap());

    Assert.assertEquals("UTC", conf.getString("database.connectionTimeZone"));
    Class<? extends java.sql.Driver> previousDriver = MySqlConnection.jdbcDriverClass;
    MySqlConnection.jdbcDriverClass = Driver.class;
    try {
      MySqlConnection.MySqlConnectionConfiguration connConfig = new MySqlConnection.MySqlConnectionConfiguration(conf);
      Assert.assertEquals("UTC", connConfig.config().getString("connectionTimeZone"));
    } finally {
      MySqlConnection.jdbcDriverClass = previousDriver;
    }
  }

  @Test
  public void testConnectionTimeZoneUsesConfiguredServerTimezone() {
    Configuration conf = createConfig(Collections.emptyMap(), "America/New_York");

    Assert.assertEquals("America/New_York", conf.getString("database.serverTimezone"));
    Assert.assertEquals("America/New_York", conf.getString("database.connectionTimeZone"));
  }

  @Test
  public void testLegacyServerTimezoneOverrideSetsConnectionTimeZone() {
    Configuration conf = createConfig(Collections.singletonMap("database.serverTimezone", "Asia/Kolkata"));

    Assert.assertEquals("Asia/Kolkata", conf.getString("database.connectionTimeZone"));
  }

  @Test
  public void testConnectionTimeZoneOverrideWinsOverServerTimezone() {
    Map<String, String> overrides = new HashMap<>();
    overrides.put("database.serverTimezone", "Asia/Kolkata");
    overrides.put("database.connectionTimeZone", "SERVER");

    Configuration conf = createConfig(overrides, "America/New_York");

    Assert.assertEquals("SERVER", conf.getString("database.connectionTimeZone"));
  }

  private static Configuration createConfig(Map<String, String> connectorOverrides) {
    return createConfig(connectorOverrides, null);
  }

  private static Configuration createConfig(Map<String, String> connectorOverrides, String serverTimezone) {
    MockContext context = new MockContext(Driver.class);
    for (Map.Entry<String, String> entry : connectorOverrides.entrySet()) {
      context.getRuntimeArguments().put("source.connector." + entry.getKey(), entry.getValue());
    }
    MySqlConfig config = new MySqlConfig("localhost", 3306, "user", "password", 1, DATABASE, serverTimezone);
    MySqlEventReader reader = new MySqlEventReader(Collections.emptySet(), config, context, new MockEventEmitter(0));
    return reader.createDebeziumConfig(Collections.emptyMap(), Collections.singleton(TABLE_ID));
  }
}
