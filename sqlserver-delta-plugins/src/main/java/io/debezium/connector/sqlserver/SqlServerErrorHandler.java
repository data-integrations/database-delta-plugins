/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.sqlserver;

import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.pipeline.ErrorHandler;

import java.sql.SQLException;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

/**
 * Error handler for SQL Server.
 *
 * Copied from Debezium and kept from the Debezium 1.9.7 behavior so only known transient SQL Server errors are
 * retried instead of retrying every {@link SQLException} indefinitely.
 *
 * @author Chris Cranford
 */
public class SqlServerErrorHandler extends ErrorHandler {

  public SqlServerErrorHandler(SqlServerConnectorConfig connectorConfig, ChangeEventQueue<?> queue,
                               SqlServerErrorHandler errorHandler) {
    super(SqlServerConnector.class, connectorConfig, queue, errorHandler);
  }

  @Override
  protected boolean isRetriable(Throwable throwable) {
    // Walk the full cause chain with a cycle guard because Debezium 2.3.x may wrap snapshot SQLExceptions
    // multiple levels deep (matching ErrorHandler.isRetriable / isCustomRetriable traversal).
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable current = throwable; current != null && visited.add(current); current = current.getCause()) {
      if (current instanceof SQLException && isTransientMessage(current.getMessage())) {
        return true;
      }
    }
    return false;
  }

  private static boolean isTransientMessage(String message) {
    if (message == null) {
      return false;
    }
    return message.contains("Connection timed out (Read failed)")
      || message.contains("Connection timed out (Write failed)")
      || message.contains("The connection has been closed.")
      || message.contains("The connection is closed.")
      || message.contains("The login failed.")
      || message.contains("Server is in script upgrade mode.")
      || message.contains("Try the statement later.")
      || message.contains("Connection reset")
      || message.contains("Socket closed")
      || message.contains("SHUTDOWN is in progress")
      || message.contains("The server failed to resume the transaction")
      || message.contains("Verify the connection properties")
      || message.contains("Broken pipe (Write failed)")
      || message.startsWith("An insufficient number of arguments were supplied for the procedure or "
                              + "function cdc.fn_cdc_get_all_changes_")
      || message.endsWith("was deadlocked on lock resources with another process and has been chosen as the "
                            + "deadlock victim. Rerun the transaction.");
  }
}
