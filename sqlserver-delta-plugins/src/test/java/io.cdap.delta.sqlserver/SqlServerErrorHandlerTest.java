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

import io.debezium.config.Configuration;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.sqlserver.SqlServerConnectorConfig;
import io.debezium.connector.sqlserver.SqlServerErrorHandler;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.util.LoggingContext;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.errors.RetriableException;
import org.junit.Assert;
import org.junit.Test;

import java.io.IOException;
import java.sql.SQLException;
import java.time.Duration;

/**
 * Tests for the shadowed {@link SqlServerErrorHandler}.
 */
public class SqlServerErrorHandlerTest {

  private static final String[] TRANSIENT_MESSAGES = new String[] {
    "Connection timed out (Read failed)",
    "Connection timed out (Write failed)",
    "The connection has been closed.",
    "The connection is closed.",
    "The login failed.",
    "Server is in script upgrade mode.",
    "Try the statement later.",
    "Connection reset",
    "Socket closed",
    "SHUTDOWN is in progress",
    "The server failed to resume the transaction",
    "Verify the connection properties",
    "Broken pipe (Write failed)",
    "An insufficient number of arguments were supplied for the procedure or "
      + "function cdc.fn_cdc_get_all_changes_dbo_orders",
    "Transaction (Process ID 55) was deadlocked on lock resources with another process "
      + "and has been chosen as the deadlock victim. Rerun the transaction."
  };

  @Test
  public void testPermanentSqlErrorFailsFast() throws Exception {
    ChangeEventQueue<DataChangeEvent> queue = newQueue();
    SqlServerErrorHandler handler = new SqlServerErrorHandler(newConfig(-1), queue, null);

    handler.setProducerThrowable(new SQLException("The SELECT permission was denied on the object 'orders'."));

    try {
      queue.poll();
      Assert.fail("Expected ConnectException for permanent SQL error");
    } catch (RetriableException e) {
      Assert.fail("Permanent SQL error must not be wrapped as RetriableException: " + e.getMessage());
    } catch (ConnectException expected) {
      Assert.assertTrue(expected.getCause() instanceof SQLException);
    }
  }

  @Test
  public void testAllTransientSqlErrorsAreRetriable() throws Exception {
    for (String message : TRANSIENT_MESSAGES) {
      ChangeEventQueue<DataChangeEvent> queue = newQueue();
      SqlServerErrorHandler handler = new SqlServerErrorHandler(newConfig(-1), queue, null);

      handler.setProducerThrowable(new SQLException(message));

      try {
        queue.poll();
        Assert.fail("Expected RetriableException for transient message: " + message);
      } catch (RetriableException expected) {
        Assert.assertTrue(expected.getCause() instanceof SQLException);
      }
    }
  }

  @Test
  public void testWrappedTransientSqlErrorIsRetriable() throws Exception {
    ChangeEventQueue<DataChangeEvent> queue = newQueue();
    SqlServerErrorHandler handler = new SqlServerErrorHandler(newConfig(-1), queue, null);

    handler.setProducerThrowable(new RuntimeException("wrapper", new SQLException("Connection reset by peer")));

    try {
      queue.poll();
      Assert.fail("Expected RetriableException for wrapped transient SQL error");
    } catch (RetriableException expected) {
      Assert.assertNotNull(expected.getCause());
    }
  }

  @Test
  public void testDeeplyNestedTransientSqlErrorAndCyclicCause() throws Exception {
    ChangeEventQueue<DataChangeEvent> queue = newQueue();
    SqlServerErrorHandler handler = new SqlServerErrorHandler(newConfig(-1), queue, null);
    Throwable nested = new RuntimeException("l1",
                                            new RuntimeException("l2",
                                                                 new ConnectException(
                                                                   new SQLException("Socket closed"))));
    handler.setProducerThrowable(nested);
    try {
      queue.poll();
      Assert.fail("Expected RetriableException for deeply nested transient SQL error");
    } catch (RetriableException expected) {
      Assert.assertSame(nested, expected.getCause());
    }

    RuntimeException cyclic = new RuntimeException("cycle") {
      @Override
      public synchronized Throwable getCause() {
        return this;
      }
    };
    TestableSqlServerErrorHandler testable = new TestableSqlServerErrorHandler(newConfig(-1), newQueue(), null);
    Assert.assertFalse(testable.checkRetriable(cyclic));
    Assert.assertFalse(testable.checkRetriable(new RuntimeException("outer", new SQLException("Invalid object name"))));
  }

  @Test
  public void testNullMessageAndNonSqlExceptionsFailFast() {
    TestableSqlServerErrorHandler handler = new TestableSqlServerErrorHandler(newConfig(-1), newQueue(), null);

    Assert.assertFalse(handler.checkRetriable(null));
    Assert.assertFalse(handler.checkRetriable(new SQLException((String) null)));
    Assert.assertFalse(handler.checkRetriable(new IOException("Connection reset")));
    Assert.assertFalse(handler.checkRetriable(new RuntimeException("boom")));
    Assert.assertFalse(handler.checkRetriable(new SQLException("Invalid object name 'dbo.missing'.")));
  }

  @Test
  public void testRetryCountPreservedAcrossReplacedHandler() throws Exception {
    SqlServerConnectorConfig config = newConfig(1);
    ChangeEventQueue<DataChangeEvent> firstQueue = newQueue();
    SqlServerErrorHandler first = new SqlServerErrorHandler(config, firstQueue, null);
    first.setProducerThrowable(new SQLException("Connection reset"));
    try {
      firstQueue.poll();
      Assert.fail("Expected first transient error to be retriable");
    } catch (RetriableException expected) {
      Assert.assertEquals(1, first.getRetries());
    }

    ChangeEventQueue<DataChangeEvent> secondQueue = newQueue();
    SqlServerErrorHandler second = new SqlServerErrorHandler(config, secondQueue, first);
    second.setProducerThrowable(new SQLException("Connection reset"));
    try {
      secondQueue.poll();
      Assert.fail("Expected ConnectException once max retries exhausted");
    } catch (RetriableException e) {
      Assert.fail("Expected non-retriable ConnectException after exhausting retries");
    } catch (ConnectException expected) {
      Assert.assertEquals(1, second.getRetries());
    }
  }

  private static SqlServerConnectorConfig newConfig(int maxRetries) {
    Configuration conf = Configuration.create()
      .with("topic.prefix", "dummy")
      .with("database.hostname", "localhost")
      .with("database.port", "1433")
      .with("database.user", "sa")
      .with("database.password", "secret")
      .with("database.names", "mydb")
      .with("errors.max.retries", maxRetries)
      .build();
    return new SqlServerConnectorConfig(conf);
  }

  private static ChangeEventQueue<DataChangeEvent> newQueue() {
    return new ChangeEventQueue.Builder<DataChangeEvent>()
      .pollInterval(Duration.ofMillis(10))
      .maxBatchSize(1)
      .maxQueueSize(2)
      .loggingContextSupplier(() -> LoggingContext.forConnector("sqlserver", "dummy", "test"))
      .build();
  }

  private static final class TestableSqlServerErrorHandler extends SqlServerErrorHandler {
    TestableSqlServerErrorHandler(SqlServerConnectorConfig connectorConfig, ChangeEventQueue<?> queue,
                                  SqlServerErrorHandler errorHandler) {
      super(connectorConfig, queue, errorHandler);
    }

    boolean checkRetriable(Throwable throwable) {
      return isRetriable(throwable);
    }
  }
}
