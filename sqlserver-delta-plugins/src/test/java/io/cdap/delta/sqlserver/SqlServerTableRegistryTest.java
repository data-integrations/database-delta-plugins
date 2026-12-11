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

/**
 * Unit tests for {@link SqlServerTableRegistry}.
 */
public class SqlServerTableRegistryTest {

  private static final String SECRET_PASSWORD = "SuperSecretPassword!9876";

  @Test
  public void testListTablesDoesNotLeakPasswordInException() {
    SqlServerConfig config = new SqlServerConfig("localhost", 1433, "testuser", SECRET_PASSWORD,
                                                 "testdb", null, "sqlserver");
    SqlServerTableRegistry registry = new SqlServerTableRegistry(config, null);
    IOException thrown = Assert.assertThrows(IOException.class, registry::listTables);
    Assert.assertNotNull(thrown.getMessage());
    Assert.assertFalse("Exception message must not contain database password",
                       thrown.getMessage().contains(SECRET_PASSWORD));
    Assert.assertFalse("Exception message must not embed password= in JDBC URL",
                       thrown.getMessage().contains("password="));
  }

  @Test
  public void testDescribeTableDoesNotLeakPasswordInException() {
    SqlServerConfig config = new SqlServerConfig("localhost", 1433, "testuser", SECRET_PASSWORD,
                                                 "testdb", null, "sqlserver");
    SqlServerTableRegistry registry = new SqlServerTableRegistry(config, null);
    IOException thrown = Assert.assertThrows(IOException.class,
                                             () -> registry.describeTable("testdb", "dbo", "orders"));
    Assert.assertNotNull(thrown.getMessage());
    Assert.assertFalse("Exception message must not contain database password",
                       thrown.getMessage().contains(SECRET_PASSWORD));
    Assert.assertFalse("Exception message must not embed password= in JDBC URL",
                       thrown.getMessage().contains("password="));
  }
}
