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
import io.debezium.connector.sqlserver.SqlServerConnectorConfig;
import io.debezium.relational.Tables;
import org.junit.Assert;
import org.junit.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Tests for the Debezium configuration created by {@link SqlServerEventReader}.
 */
public class SqlServerEventReaderTest {
  private static final String DATABASE = "mydb";
  private static final String TABLE_ID = "dbo.orders";

  @Test
  public void testDefaultConfig() {
    Configuration conf = createConfig(Collections.emptyMap());

    Assert.assertEquals(DATABASE, conf.getString("database.names"));
    Assert.assertEquals(TABLE_ID, conf.getString("table.include.list"));
    Assert.assertNull(conf.getString("column.include.list"));
    Assert.assertNull(conf.getString("column.exclude.list"));
  }

  @Test
  public void testColumnBlacklistExcludesColumn() {
    Configuration conf = createConfig(Collections.singletonMap("column.blacklist", TABLE_ID + ".secret_col"));

    Assert.assertEquals(TABLE_ID + ".secret_col", conf.getString("column.exclude.list"));
    Tables.ColumnNameFilter columnFilter = new SqlServerConnectorConfig(conf).getColumnFilter();
    Assert.assertFalse(columnFilter.matches(DATABASE, "dbo", "orders", "secret_col"));
    Assert.assertTrue(columnFilter.matches(DATABASE, "dbo", "orders", "id"));
  }

  @Test
  public void testColumnWhitelistIncludesOnlyListedColumns() {
    Configuration conf = createConfig(Collections.singletonMap("column.whitelist", TABLE_ID + ".id"));

    Assert.assertEquals(TABLE_ID + ".id", conf.getString("column.include.list"));
    Tables.ColumnNameFilter columnFilter = new SqlServerConnectorConfig(conf).getColumnFilter();
    Assert.assertTrue(columnFilter.matches(DATABASE, "dbo", "orders", "id"));
    Assert.assertFalse(columnFilter.matches(DATABASE, "dbo", "orders", "secret_col"));
  }

  @Test
  public void testDatabaseDbnameOverridesDatabaseNames() {
    Configuration conf = createConfig(Collections.singletonMap("database.dbname", "otherdb"));

    Assert.assertEquals("otherdb", conf.getString("database.names"));
  }

  @Test
  public void testTableWhitelistOverridesTableIncludeList() {
    Configuration conf = createConfig(Collections.singletonMap("table.whitelist", "dbo.customers"));

    Assert.assertEquals("dbo.customers", conf.getString("table.include.list"));
  }

  @Test
  public void testStoreOnlyMonitoredTablesDdl() {
    Configuration conf = createConfig(
      Collections.singletonMap("database.history.store.only.monitored.tables.ddl", "true"));

    Assert.assertEquals("true", conf.getString("schema.history.internal.store.only.captured.tables.ddl"));
    Assert.assertNull(conf.getString("schema.history.internal.store.only.monitored.tables.ddl"));
  }

  @Test
  public void testNewKeyWinsOverLegacyKey() {
    Map<String, String> overrides = new HashMap<>();
    overrides.put("table.whitelist", "dbo.legacy");
    overrides.put("table.include.list", "dbo.customers");

    Configuration conf = createConfig(overrides);

    Assert.assertEquals("dbo.customers", conf.getString("table.include.list"));
  }

  private static Configuration createConfig(Map<String, String> connectorOverrides) {
    MockContext context = new MockContext(SQLServerDriver.class);
    for (Map.Entry<String, String> entry : connectorOverrides.entrySet()) {
      context.getRuntimeArguments().put("source.connector." + entry.getKey(), entry.getValue());
    }
    SqlServerConfig config = new SqlServerConfig("localhost", 1433, "user", "password", DATABASE, null, "sqlserver");
    SqlServerEventReader reader = new SqlServerEventReader(Collections.emptySet(), config, context,
                                                           new MockEventEmitter(0));
    return reader.createDebeziumConfig(Collections.emptyMap(), Collections.singleton(TABLE_ID));
  }
}
