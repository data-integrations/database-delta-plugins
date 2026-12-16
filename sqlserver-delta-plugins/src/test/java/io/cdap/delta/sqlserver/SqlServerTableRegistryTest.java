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

import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Unit tests for {@link SqlServerTableRegistry}.
 */
public class SqlServerTableRegistryTest {

  private static final String SECRET_PASSWORD = "SuperSecretPassword_98765!";

  @Test
  public void testListTablesDoesNotLeakPasswordInException() throws SQLException {
    SqlServerConfig config = new SqlServerConfig(
      "sqlserver-host", 1433, "testuser", SECRET_PASSWORD, "testdb", null, "mssql");
    SqlServerTableRegistry registry = new SqlServerTableRegistry(config, null);

    List<Driver> removed = deregisterAllDrivers();
    try {
      registry.listTables();
      Assert.fail("Expected IOException when no JDBC driver is registered");
    } catch (IOException e) {
      String msg = e.getMessage();
      Assert.assertNotNull(msg);
      Assert.assertTrue("Expected JDBC URL in message, got: " + msg,
                        msg.contains("jdbc:sqlserver://sqlserver-host:1433;databaseName=testdb"));
      Assert.assertFalse("Password must not appear in exception message", msg.contains(SECRET_PASSWORD));
      Assert.assertFalse("password= parameter must not appear in JDBC URL", msg.contains("password="));
    } finally {
      registerDrivers(removed);
    }
  }

  @Test
  public void testDescribeTableDoesNotLeakPasswordInException() throws Exception {
    SqlServerConfig config = new SqlServerConfig(
      "sqlserver-host", 1433, "testuser", SECRET_PASSWORD, "testdb", null, "mssql");
    SqlServerTableRegistry registry = new SqlServerTableRegistry(config, null);

    List<Driver> removed = deregisterAllDrivers();
    try {
      registry.describeTable("testdb", "dbo", "orders");
      Assert.fail("Expected IOException when no JDBC driver is registered");
    } catch (IOException e) {
      String msg = e.getMessage();
      Assert.assertNotNull(msg);
      Assert.assertTrue("Expected JDBC URL in message, got: " + msg,
                        msg.contains("jdbc:sqlserver://sqlserver-host:1433;databaseName=testdb"));
      Assert.assertFalse("Password must not appear in exception message", msg.contains(SECRET_PASSWORD));
      Assert.assertFalse("password= parameter must not appear in JDBC URL", msg.contains("password="));
    } finally {
      registerDrivers(removed);
    }
  }

  private static List<Driver> deregisterAllDrivers() throws SQLException {
    List<Driver> drivers = Collections.list(DriverManager.getDrivers());
    List<Driver> removed = new ArrayList<>();
    for (Driver driver : drivers) {
      DriverManager.deregisterDriver(driver);
      removed.add(driver);
    }
    return removed;
  }

  private static void registerDrivers(List<Driver> drivers) throws SQLException {
    for (Driver driver : drivers) {
      DriverManager.registerDriver(driver);
    }
  }
}
