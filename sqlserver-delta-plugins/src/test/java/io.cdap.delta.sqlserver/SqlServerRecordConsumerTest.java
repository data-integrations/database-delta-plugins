/*
 * Copyright © 2022 Cask Data, Inc.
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
import io.cdap.delta.api.DDLEvent;
import io.cdap.delta.api.DDLOperation;
import io.cdap.delta.api.DMLEvent;
import io.cdap.delta.api.DMLOperation;
import io.cdap.delta.api.DeltaFailureRuntimeException;
import io.cdap.delta.api.DeltaSourceContext;
import io.cdap.delta.api.Offset;
import io.cdap.delta.api.SourceTable;
import io.cdap.delta.plugin.mock.MockContext;
import io.cdap.delta.plugin.mock.MockEventEmitter;
import org.apache.kafka.connect.data.ConnectSchema;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

@RunWith(MockitoJUnitRunner.class)
public class SqlServerRecordConsumerTest {
  private static final String DATABASE = "AdventureWorks2014";

  private static final Schema KEY_SCHEMA = SchemaBuilder.struct()
    .field("id", Schema.INT32_SCHEMA)
    .build();
  private static final Schema ROW_SCHEMA = SchemaBuilder.struct().optional()
    .field("id", Schema.INT32_SCHEMA)
    .field("name", Schema.OPTIONAL_STRING_SCHEMA)
    .build();
  private static final Schema SOURCE_SCHEMA = SchemaBuilder.struct()
    .field("db", Schema.STRING_SCHEMA)
    .field("schema", Schema.STRING_SCHEMA)
    .field("table", Schema.STRING_SCHEMA)
    .build();
  private static final Schema VALUE_SCHEMA = SchemaBuilder.struct()
    .field("before", ROW_SCHEMA)
    .field("after", ROW_SCHEMA)
    .field("source", SOURCE_SCHEMA)
    .field("op", Schema.STRING_SCHEMA)
    .field("ts_ms", Schema.OPTIONAL_INT64_SCHEMA)
    .build();
  private static final Schema VALUE_SCHEMA_WITHOUT_SOURCE = SchemaBuilder.struct()
    .field("before", ROW_SCHEMA)
    .field("after", ROW_SCHEMA)
    .field("op", Schema.STRING_SCHEMA)
    .field("ts_ms", Schema.OPTIONAL_INT64_SCHEMA)
    .build();

  @Test
  public void testInsertIsEmitted() {
    MockEventEmitter emitter = new MockEventEmitter(3);
    SqlServerRecordConsumer consumer = createConsumer(emitter, "sales", "dbo", "orders");

    consumer.accept(createInsert("dummy.sales.dbo.orders", "sales", "dbo", "orders"));

    assertTableReplicated(emitter, "sales", "dbo", "orders");
  }

  @Test
  public void testDatabaseNameWithDots() {
    MockEventEmitter emitter = new MockEventEmitter(3);
    SqlServerRecordConsumer consumer = createConsumer(emitter, "sales.prod", "dbo", "orders");

    // Debezium keeps '.' in the database part of the topic name, so the topic has extra parts.
    consumer.accept(createInsert("dummy.sales.prod.dbo.orders", "sales.prod", "dbo", "orders"));

    assertTableReplicated(emitter, "sales.prod", "dbo", "orders");
  }

  @Test
  public void testDatabaseNameWithMultipleDots() {
    MockEventEmitter emitter = new MockEventEmitter(3);
    SqlServerRecordConsumer consumer = createConsumer(emitter, "a.b.c", "sales", "orders");

    consumer.accept(createInsert("dummy.a.b.c.sales.orders", "a.b.c", "sales", "orders"));

    assertTableReplicated(emitter, "a.b.c", "sales", "orders");
  }

  @Test
  public void testTableNameIsSanitizedInTopic() {
    MockEventEmitter emitter = new MockEventEmitter(3);
    SqlServerRecordConsumer consumer = createConsumer(emitter, "sales", "dbo", "Order Details");

    // Debezium replaces characters such as ' ' with '_' in topic names, but the source struct has the raw name.
    // The raw name finds the table; events keep the name from the topic.
    consumer.accept(createInsert("dummy.sales.dbo.Order_Details", "sales", "dbo", "Order Details"));

    assertTableReplicated(emitter, "sales", "dbo", "Order_Details");
  }

  @Test
  public void testTableNameWithDots() {
    MockEventEmitter emitter = new MockEventEmitter(3);
    SqlServerRecordConsumer consumer = createConsumer(emitter, "sales", "dbo", "a.b");

    consumer.accept(createInsert("dummy.sales.dbo.a.b", "sales", "dbo", "a.b"));

    assertTableReplicated(emitter, "sales", "dbo", "a.b");
  }

  @Test
  public void testTableCreatedBeforeUpgradeKeepsItsName() {
    // A pipeline that replicated all tables before the upgrade created the table as 'Sales_Ops.Order_Details'.
    MockEventEmitter emitter = new MockEventEmitter(1);
    Set<String> ddlEventSent = new HashSet<>(Collections.singleton("Sales_Ops.Order_Details"));
    SqlServerRecordConsumer consumer = new SqlServerRecordConsumer(new MockContext(SQLServerDriver.class), emitter,
                                                                   "sales", ddlEventSent, new HashMap<>(),
                                                                   new Offset(), true);

    consumer.accept(createInsert("dummy.sales.Sales_Ops.Order_Details", "sales", "Sales Ops", "Order Details"));

    Assert.assertEquals(Collections.emptyList(), emitter.getDdlEvents());
    Assert.assertEquals(1, emitter.getDmlEvents().size());
    Assert.assertEquals("Sales_Ops", emitter.getDmlEvents().get(0).getOperation().getSchemaName());
    Assert.assertEquals("Order_Details", emitter.getDmlEvents().get(0).getOperation().getTableName());
  }

  @Test
  public void testTableNameWithDelimiterIsNotPersisted() {
    // ddl_event_sent is persisted as a ',' separated list, so the table id must not contain ','.
    MockEventEmitter emitter = new MockEventEmitter(3);
    SqlServerRecordConsumer consumer = new SqlServerRecordConsumer(new MockContext(SQLServerDriver.class), emitter,
                                                                   "sales", new HashSet<>(), new HashMap<>(),
                                                                   new Offset(), false);

    consumer.accept(createInsert("dummy.sales.dbo.a_b", "sales", "dbo", "a,b"));

    Assert.assertEquals(1, emitter.getDmlEvents().size());
    DMLEvent insert = emitter.getDmlEvents().get(0);
    Assert.assertEquals("a_b", insert.getOperation().getTableName());
    Assert.assertEquals("dbo.a_b", insert.getOffset().get().get(SqlServerOffset.DDL_EVENT_SENT));
  }

  @Test
  public void testRecordWithoutSourceInfoIsSkipped() {
    MockEventEmitter emitter = new MockEventEmitter(0);
    SqlServerRecordConsumer consumer = new SqlServerRecordConsumer(new MockContext(SQLServerDriver.class), emitter,
                                                                   "sales", new HashSet<>(), new HashMap<>(),
                                                                   new Offset(), false);

    Struct value = new Struct(VALUE_SCHEMA_WITHOUT_SOURCE)
      .put("after", createRow(1, "alice"))
      .put("op", "c");
    consumer.accept(createRecord("dummy.sales.dbo.orders", value));

    Assert.assertTrue(emitter.getDdlEvents().isEmpty());
    Assert.assertTrue(emitter.getDmlEvents().isEmpty());
  }

  @Test
  public void testRecordWithEmptyTableNameIsSkipped() {
    MockEventEmitter emitter = new MockEventEmitter(0);
    SqlServerRecordConsumer consumer = new SqlServerRecordConsumer(new MockContext(SQLServerDriver.class), emitter,
                                                                   "sales", new HashSet<>(), new HashMap<>(),
                                                                   new Offset(), false);

    consumer.accept(createInsert("dummy.sales.dbo.", "sales", "dbo", ""));

    Assert.assertTrue(emitter.getDdlEvents().isEmpty());
    Assert.assertTrue(emitter.getDmlEvents().isEmpty());
  }

  @Test
  public void testTableNotReplicatedIsSkipped() {
    MockEventEmitter emitter = new MockEventEmitter(0);
    SqlServerRecordConsumer consumer = createConsumer(emitter, "sales", "dbo", "orders");

    consumer.accept(createInsert("dummy.sales.dbo.customers", "sales", "dbo", "customers"));

    Assert.assertTrue(emitter.getDdlEvents().isEmpty());
    Assert.assertTrue(emitter.getDmlEvents().isEmpty());
  }

  @Test(expected = DeltaFailureRuntimeException.class)
  public void testTableWithoutPrimaryKey() {
    DeltaSourceContext context = new MockContext(SQLServerDriver.class);
    MockEventEmitter eventEmitter = new MockEventEmitter(5);
    SqlServerRecordConsumer sqlServerRecordConsumer = new SqlServerRecordConsumer
      (context, eventEmitter, DATABASE, new HashSet<>(), new HashMap<>(), new Offset(), true);
    SourceRecord sourceRecordMock = Mockito.mock(SourceRecord.class);
    List<Field> fields = Arrays.asList(new Field("op", 0, new ConnectSchema(Schema.Type.STRING)),
                                       new Field("source", 1, SOURCE_SCHEMA));
    Struct valueStruct = new Struct(new ConnectSchema(Schema.Type.STRUCT, false, null,
                                                      null, null, null, null, fields, null, null));
    valueStruct.put("op", "c");
    valueStruct.put("source", new Struct(SOURCE_SCHEMA).put("db", DATABASE).put("schema", "dbo").put("table", "npe"));
    Mockito.when(sourceRecordMock.value()).thenReturn(valueStruct);
    Mockito.when(sourceRecordMock.sourceOffset()).thenReturn(new HashMap() {{
      put("snapshot", true);
    }});
    //setting primary key as NULL
    Mockito.when(sourceRecordMock.key()).thenReturn(null);
    sqlServerRecordConsumer.accept(sourceRecordMock);
  }

  private static SqlServerRecordConsumer createConsumer(MockEventEmitter emitter, String database, String schema,
                                                        String table) {
    Map<String, SourceTable> sourceTableMap = new HashMap<>();
    sourceTableMap.put(schema + "." + table, new SourceTable(database, table, schema, Collections.emptySet(),
                                                             Collections.emptySet(), Collections.emptySet()));
    return new SqlServerRecordConsumer(new MockContext(SQLServerDriver.class), emitter, database, new HashSet<>(),
                                       sourceTableMap, new Offset(), false);
  }

  private static SourceRecord createInsert(String topic, String database, String schema, String table) {
    Struct source = new Struct(SOURCE_SCHEMA)
      .put("db", database)
      .put("schema", schema)
      .put("table", table);
    Struct value = new Struct(VALUE_SCHEMA)
      .put("after", createRow(1, "alice"))
      .put("source", source)
      .put("op", "c")
      .put("ts_ms", 1000L);
    return createRecord(topic, value);
  }

  private static Struct createRow(int id, @Nullable String name) {
    return new Struct(ROW_SCHEMA).put("id", id).put("name", name);
  }

  private static SourceRecord createRecord(String topic, Struct value) {
    Map<String, Object> sourceOffset = new HashMap<>();
    sourceOffset.put("snapshot", true);
    Struct key = new Struct(KEY_SCHEMA).put("id", 1);
    return new SourceRecord(Collections.emptyMap(), sourceOffset, topic, null, KEY_SCHEMA, key,
                            value.schema(), value);
  }

  private static void assertTableReplicated(MockEventEmitter emitter, String database, String schema, String table) {
    List<DDLOperation.Type> ddlOperations = emitter.getDdlEvents().stream()
      .map(event -> event.getOperation().getType())
      .collect(Collectors.toList());
    Assert.assertEquals(Arrays.asList(DDLOperation.Type.CREATE_DATABASE, DDLOperation.Type.CREATE_TABLE),
                        ddlOperations);
    DDLEvent createTable = emitter.getDdlEvents().get(1);
    Assert.assertEquals(database, createTable.getOperation().getDatabaseName());
    Assert.assertEquals(schema, createTable.getOperation().getSchemaName());
    Assert.assertEquals(table, createTable.getOperation().getTableName());
    Assert.assertEquals(Collections.singletonList("id"), createTable.getPrimaryKey());

    Assert.assertEquals(1, emitter.getDmlEvents().size());
    DMLEvent insert = emitter.getDmlEvents().get(0);
    Assert.assertEquals(DMLOperation.Type.INSERT, insert.getOperation().getType());
    Assert.assertEquals(database, insert.getOperation().getDatabaseName());
    Assert.assertEquals(schema, insert.getOperation().getSchemaName());
    Assert.assertEquals(table, insert.getOperation().getTableName());
    Assert.assertEquals(Integer.valueOf(1), insert.getRow().get("id"));
    Assert.assertEquals("alice", insert.getRow().get("name"));
  }
}
