/*
 * Copyright © 2020 Cask Data, Inc.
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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableMap;
import io.cdap.delta.api.DeltaSourceContext;
import io.cdap.delta.api.EventEmitter;
import io.cdap.delta.api.EventReader;
import io.cdap.delta.api.Offset;
import io.cdap.delta.api.SourceTable;
import io.cdap.delta.api.StopContext;
import io.cdap.delta.plugin.common.DBSchemaHistory;
import io.cdap.delta.plugin.common.DebeziumLegacyConfigs;
import io.cdap.delta.plugin.common.NotifyingCompletionCallback;
import io.cdap.delta.plugin.common.RuntimeArguments;
import io.debezium.config.Configuration;
import io.debezium.connector.sqlserver.SourceInfo;
import io.debezium.connector.sqlserver.SqlServerConnection;
import io.debezium.connector.sqlserver.SqlServerConnector;
import io.debezium.embedded.EmbeddedEngine;
import io.debezium.util.Strings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.Driver;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Sql server event reader
 */
public class SqlServerEventReader implements EventReader {
  private static final Logger LOG = LoggerFactory.getLogger(SqlServerEventReader.class);
  private static final String SOURCE_CONNECTOR_PREFIX = "source.connector.";
  // With Debezium 1.x this reader set 'table.whitelist' and 'database.dbname', so user supplied values replaced
  // the replicated table list and database name. Keep that behavior with the Debezium 2.x keys.
  private static final Map<String, String> LEGACY_KEYS = ImmutableMap.of(
    "table.whitelist", "table.include.list",
    "database.dbname", "database.names");
  private final SqlServerConfig config;
  private final EventEmitter emitter;
  private final DeltaSourceContext context;
  private final ExecutorService executorService;
  private final Set<SourceTable> tables;
  private final Map<String, String> debeziumConnectorConfigs;
  private volatile boolean failedStopping;
  private EmbeddedEngine engine;

  public SqlServerEventReader(Set<SourceTable> tables, SqlServerConfig config,
                              DeltaSourceContext context, EventEmitter emitter) {
    this.config = config;
    this.emitter = emitter;
    this.context = context;
    this.tables = tables;
    // Debezium 2.x loads connector classes through the thread context classloader, so the engine thread
    // must use the plugin classloader.
    ClassLoader pluginClassLoader = getClass().getClassLoader();
    this.executorService = Executors.newSingleThreadScheduledExecutor(runnable -> {
      Thread thread = new Thread(runnable);
      thread.setContextClassLoader(pluginClassLoader);
      return thread;
    });
    this.failedStopping = false;
    this.debeziumConnectorConfigs = RuntimeArguments.extractPrefixed(SOURCE_CONNECTOR_PREFIX,
                                                                     context.getRuntimeArguments());
  }

  @Override
  public void start(Offset offset) {

    LOG.info("starting event reader with offset:");
    for (Map.Entry<String, String> entry : offset.get().entrySet()) {
      LOG.info(" {} = {}", entry.getKey(), entry.getValue());
    }
    // load sql server jdbc driver into class loader and use this loaded jdbc class to set the static factory
    // variable in SqlServerConnection for instantiation purpose later on.
    Class<? extends Driver> jdbcDriverClass = context.loadPluginClass(config.getJDBCPluginId());
    SqlServerConnection.jdbcDriverClass = jdbcDriverClass;


    // this is needed since sql server does not return the database information in the record
    String databaseName = config.getDatabase();

    Map<String, SourceTable> sourceTableMap = tables.stream().collect(
      Collectors.toMap(
        t -> {
          String schema = t.getSchema();
          String table = t.getTable();
          return schema == null ? table : schema + "." + table;
        }, t -> t));

    Map<String, String> state = offset.get(); // this will never be null
    // offset config
    String isSnapshotCompleted = state.getOrDefault(SqlServerConstantOffsetBackingStore.SNAPSHOT_COMPLETED, "");
    Configuration debeziumConf = createDebeziumConfig(state, sourceTableMap.keySet());

    DBSchemaHistory.deltaRuntimeContext = context;

    String ddlEventSentStr = state.get(SqlServerOffset.DDL_EVENT_SENT);
    Set<String> ddlEventSent = Strings.isNullOrEmpty(ddlEventSentStr) ? new HashSet<>() :
      new HashSet<>(Arrays.asList(ddlEventSentStr.split(SqlServerOffset.DELIMITER)));

    /*
     * All snapshot events or schema history record have same position/offset
     * if replicator was stopped  or paused from middle of snapshot, it
     * will resume from beginning.
     */
    if (offset.get().isEmpty() || !"true".equalsIgnoreCase(isSnapshotCompleted)) {
      ddlEventSent.clear();
      try {
        DBSchemaHistory.wipeHistory();
      } catch (IOException e) {
        throw new RuntimeException("Unable to wipe schema history at start of replication.", e);
      }
    }

    ClassLoader oldCL = Thread.currentThread().getContextClassLoader();
    Thread.currentThread().setContextClassLoader(getClass().getClassLoader());

    try {
      LOG.info("creating new EmbeddedEngine...");
      // Create the engine with this configuration ...
      engine = EmbeddedEngine.create()
        .notifying(new SqlServerRecordConsumer(context, emitter, databaseName, ddlEventSent, sourceTableMap, offset,
                                               config.getReplicateExistingData()))
        .using(debeziumConf)
        .using(new NotifyingCompletionCallback(context))
        .build();
      executorService.submit(engine);
    } finally {
      Thread.currentThread().setContextClassLoader(oldCL);
    }
  }

  /**
   * Creates the Debezium connector configuration. Connector configs supplied through runtime arguments override the
   * defaults, and Debezium 1.x config keys in them are translated to their Debezium 2.x names.
   */
  @VisibleForTesting
  Configuration createDebeziumConfig(Map<String, String> state, Set<String> tableIds) {
    String replicationConnectorName = "delta" + context.getInstanceId();
    Configuration.Builder configBuilder = Configuration.create()
      .with("connector.class", SqlServerConnector.class.getName())
      .with("offset.storage", SqlServerConstantOffsetBackingStore.class.getName())
      .with("offset.flush.interval.ms", 1000)
      /* bind offset configs with debeizumConf */
      .with("change_lsn", state.getOrDefault(SourceInfo.CHANGE_LSN_KEY, ""))
      .with("commit_lsn", state.getOrDefault(SourceInfo.COMMIT_LSN_KEY, ""))
      .with("snapshot", state.getOrDefault(SourceInfo.SNAPSHOT_KEY, ""))
      .with("snapshot_completed", state.getOrDefault(SqlServerConstantOffsetBackingStore.SNAPSHOT_COMPLETED, ""))
      /* begin connector properties */
      .with("name", replicationConnectorName)
      .with("database.hostname", config.getHost())
      .with("database.port", config.getPort())
      .with("database.user", config.getUser())
      .with("database.password", config.getPassword())
      .with("schema.history.internal", DBSchemaHistory.class.getName())
      .with("database.names", config.getDatabase())
      .with("table.include.list", String.join(",", tableIds))
      .with("topic.prefix", "dummy") // this is the kafka topic prefix for hosted debezium - it doesn't matter
      .with("database.serverTimezone", config.getServerTimezone())
      .with("snapshot.mode", config.getReplicateExistingData() ? "initial" : "schema_only")
      .with(SqlServerConstantOffsetBackingStore.REPLICATION_CONNECTOR_NAME, replicationConnectorName);

    LOG.info("Overriding sql server connector configs with arguments {}", debeziumConnectorConfigs);
    Map<String, String> overrides = DebeziumLegacyConfigs.translate(debeziumConnectorConfigs, LEGACY_KEYS);
    for (Map.Entry<String, String> entry: overrides.entrySet()) {
      configBuilder = configBuilder.with(entry.getKey(), entry.getValue());
    }

    return configBuilder.build();
  }

  @Override
  public void stop(StopContext stopContext) throws InterruptedException {
    LOG.info("Stopping debezium engine, reason: " + stopContext.getOrigin());
    // Debezium engine is implicitly stopped as part of this call
    // Refer EmbeddedEngine docs
    executorService.shutdownNow();
    if (!executorService.awaitTermination(2, TimeUnit.MINUTES)) {
      failedStopping = true;
      LOG.warn("Unable to cleanly shutdown reader within the timeout.");
    }
  }

  @VisibleForTesting
  boolean failedToStop() {
    return failedStopping;
  }
}
