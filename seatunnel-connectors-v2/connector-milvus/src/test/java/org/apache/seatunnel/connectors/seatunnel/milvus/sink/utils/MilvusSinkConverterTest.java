/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.seatunnel.connectors.seatunnel.milvus.sink.utils;

import com.google.gson.Gson;
import com.google.gson.JsonArray;
import io.milvus.response.QueryResultsWrapper;
import org.apache.seatunnel.connectors.seatunnel.milvus.source.utils.MilvusSourceConverter;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import io.milvus.v2.common.DataType;
import io.milvus.v2.exception.DataNotMatchException;
import io.milvus.v2.service.vector.request.InsertReq;
import io.milvus.v2.utils.DataUtils;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.collection.request.CreateCollectionReq.FieldSchema;
import io.milvus.v2.service.collection.response.DescribeCollectionResp;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.CommonOptions;
import org.apache.seatunnel.api.table.type.GeometryType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.connectors.seatunnel.milvus.common.MilvusConstants;
import org.apache.seatunnel.connectors.seatunnel.milvus.exception.MilvusConnectorException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class MilvusSinkConverterTest {

    private final MilvusSinkConverter converter = new MilvusSinkConverter();

    @Test
    void preservesNestedArraysAndNullStructPositionsThroughSourceAndSink() {
        CreateCollectionReq.StructFieldSchema schema = CreateCollectionReq.StructFieldSchema.builder()
                .name("objects").maxCapacity(16).nullable(true)
                .fields(Collections.singletonList(FieldSchema.builder().name("bounding_box")
                        .dataType(DataType.Array).elementType(DataType.Float).maxCapacity(4)
                        .isNullable(true).elementNullable(true).build())).build();
        PhysicalColumn column = MilvusSourceConverter.convertStructFieldToColumn(schema);
        TableSchema table = TableSchema.builder().column(column).build();
        QueryResultsWrapper.RowRecord record = new QueryResultsWrapper.RowRecord();
        Map<String, Object> first = new HashMap<>();
        first.put("bounding_box", Arrays.asList(1.5f, null, 3.5f));
        Map<String, Object> last = new HashMap<>();
        last.put("bounding_box", Collections.emptyList());
        record.put("objects", Arrays.asList(first, null, last));
        SeaTunnelRow row = new MilvusSourceConverter(table)
                .convertToSeaTunnelRow(record, table, "source", "_default");
        FieldSchema target = FieldSchema.builder().name("objects").dataType(DataType.Array)
                .elementType(DataType.Struct).build();
        Object converted = converter.convertByMilvusType(target, row.getField(0));
        Assertions.assertEquals(new Gson().toJsonTree(Arrays.asList(first, null, last)),
                new Gson().toJsonTree(converted));
        // SDK 3.0.14 accepts nullable parent fields and sub-fields, but rejects bare
        // null Struct elements. Preserve the input so this fails instead of losing data.
        DescribeCollectionResp description = DescribeCollectionResp.builder()
                .collectionName("target")
                .collectionSchema(CreateCollectionReq.CollectionSchema.builder()
                        .fieldSchemaList(Collections.singletonList(FieldSchema.builder().name("id")
                                .dataType(DataType.Int64).isPrimaryKey(true).build()))
                        .structFields(Collections.singletonList(schema)).build()).build();
        JsonObject data = new JsonObject();
        data.addProperty("id", 1L);
        data.add("objects", new Gson().toJsonTree(converted));
        Assertions.assertThrows(DataNotMatchException.class,
                () -> new DataUtils.InsertBuilderWrapper().convertGrpcInsertRequest(
                        InsertReq.builder().collectionName("target").data(Collections.singletonList(data)).build(),
                        description));
    }

    @Test
    void specialVectorsPreserveBackingBytesRegardlessOfBufferPosition() {
        DataType[] targets = {DataType.BinaryVector, DataType.Int8Vector,
                DataType.Float16Vector, DataType.BFloat16Vector};
        SeaTunnelDataType<?>[] sources = {
                org.apache.seatunnel.api.table.type.VectorType.VECTOR_BINARY_TYPE,
                org.apache.seatunnel.api.table.type.VectorType.VECTOR_INT8_TYPE,
                org.apache.seatunnel.api.table.type.VectorType.VECTOR_FLOAT16_TYPE,
                org.apache.seatunnel.api.table.type.VectorType.VECTOR_BFLOAT16_TYPE};
        byte[] bytes = {1, -2, 0, 127, -128, 3, 4, 5};
        for (int t = 0; t < targets.length; t++) {
            FieldSchema field = FieldSchema.builder().name("special").dataType(targets[t]).build();
            for (int position : new int[] {0, bytes.length}) {
                ByteBuffer buffer = ByteBuffer.allocate(bytes.length);
                buffer.put(bytes).position(position);
                for (int retry = 0; retry < 2; retry++) {
                    Object actual = converter.convertByMilvusType(field, buffer);
                    Assertions.assertEquals(new Gson().toJsonTree(bytes), actual);
                    Assertions.assertEquals(actual, converter.convertBySeaTunnelType(sources[t], false, buffer));
                    Assertions.assertEquals(position, buffer.position());
                    Assertions.assertEquals(bytes.length, buffer.limit());
                    Assertions.assertArrayEquals(bytes, buffer.array());
                }
            }
        }
    }


    @Test
    void convertsGenericVectorArrayUsingTargetChildAndFieldNames() {
        CatalogTable table = vectorArrayTable();
        DescribeCollectionResp target = vectorArrayTarget(4096, 2);
        Float[] first = {1.5f, -2.5f};
        Float[] second = {3.5f, -4.5f};
        for (int count : new int[] {1, 2, 4096}) {
            Float[][] vectors = new Float[count][];
            Arrays.fill(vectors, first);
            vectors[count - 1] = second;
            SeaTunnelRow row = new SeaTunnelRow(new Object[] {vectors});
            for (int retry = 0; retry < 2; retry++) {
                JsonObject result = converter.buildMilvusData(table, target,
                        Collections.singletonMap("colbert", "tokens"), row, false);
                JsonArray structs = result.getAsJsonArray("tokens");
                Assertions.assertEquals(count, structs.size());
                JsonArray embedding = structs.get(count - 1).getAsJsonObject().getAsJsonArray("vector");
                Assertions.assertEquals(3.5f, embedding.get(0).getAsFloat());
                Assertions.assertEquals(-4.5f, embedding.get(1).getAsFloat());
            }
            Assertions.assertArrayEquals(new Float[] {1.5f, -2.5f}, first);
            Assertions.assertArrayEquals(new Float[] {3.5f, -4.5f}, second);
        }
    }

    @Test
    void leavesVectorArrayCompatibilityToServer() {
        for (Float[][] vectors : new Float[][][] {
                {}, {null}, {{1.0f}}, {{null, 2.0f}}, {{Float.NaN, 2.0f}},
                {{1.0f, 2.0f}, {3.0f, 4.0f}, {5.0f, 6.0f}}}) {
            JsonObject result = converter.buildMilvusData(vectorArrayTable(), vectorArrayTarget(2, 3),
                    Collections.singletonMap("colbert", "tokens"), new SeaTunnelRow(new Object[] {vectors}), false);
            Assertions.assertEquals(vectors.length, result.getAsJsonArray("tokens").size());
        }
        DescribeCollectionResp wrongTarget = buildDescribeCollectionResp(
                FieldSchema.builder().name("tokens").dataType(DataType.FloatVector).dimension(2).build());
        JsonObject result = converter.buildMilvusData(vectorArrayTable(), wrongTarget,
                Collections.singletonMap("colbert", "tokens"),
                new SeaTunnelRow(new Object[] {new Float[][] {{1.0f, 2.0f}}}), false);
        Assertions.assertEquals(com.google.gson.JsonParser.parseString("[[1,2]]"), result.get("tokens"));
    }

    @Test
    void usesExistingStructChildName() {
        DescribeCollectionResp target = vectorArrayTarget(4096, 2);
        target.getCollectionSchema().getStructFields().get(0).getFields().get(0).setName("custom");
        JsonObject result = converter.buildMilvusData(vectorArrayTable(), target,
                Collections.singletonMap("colbert", "tokens"),
                new SeaTunnelRow(new Object[] {new Float[][] {{1.0f, 2.0f}}}), false);
        Assertions.assertEquals(2, result.getAsJsonArray("tokens").get(0).getAsJsonObject()
                .getAsJsonArray("custom").size());
        Assertions.assertTrue(converter.buildMilvusData(vectorArrayTable(), target,
                Collections.singletonMap("colbert", "tokens"), new SeaTunnelRow(new Object[] {null}), false)
                .get("tokens").isJsonNull());
    }

    @Test
    void preservesExistingJsonStructArrayConversion() {
        FieldSchema field = FieldSchema.builder().name("clips")
                .dataType(DataType.Array).elementType(DataType.Struct).maxCapacity(4096).build();
        Object result = converter.convertByMilvusType(field,
                new String[] {"{\"embedding\":[1,2],\"label\":\"a\"}"});
        JsonObject struct = (JsonObject) ((List<?>) result).get(0);
        Assertions.assertEquals("a", struct.get("label").getAsString());
        Assertions.assertEquals(2, struct.getAsJsonArray("embedding").size());
    }

    @Test
    void preservesLegacyStructArrayThroughRowConversion() {
        CatalogTable table = buildCatalogTable(new SeaTunnelRowType(new String[] {"colbert"},
                new SeaTunnelDataType<?>[] {ArrayType.STRING_ARRAY_TYPE}));
        String[] structs = {"{\"vector\":[1,2],\"label\":\"a\"}", "{\"vector\":[3,4],\"label\":\"b\"}"};
        JsonObject result = converter.buildMilvusData(table, vectorArrayTarget(4096, 2),
                Collections.singletonMap("colbert", "tokens"), new SeaTunnelRow(new Object[] {structs}), false);
        Assertions.assertEquals(com.google.gson.JsonParser.parseString("[" + String.join(",", structs) + "]"),
                result.get("tokens"));
        Assertions.assertTrue(converter.buildMilvusData(table, vectorArrayTarget(4096, 2),
                Collections.singletonMap("colbert", "tokens"), new SeaTunnelRow(new Object[] {null}), false)
                .get("tokens").isJsonNull());
    }

    @Test
    void preservesJsonStringsElementsAndNulls() {
        FieldSchema target = FieldSchema.builder().name("metadata").dataType(DataType.JSON).build();
        for (String json : Arrays.asList("{\"label\":\"a\",\"vector\":[1,2]}", "[[1,2],[3,4]]", "\"text\"", "null")) {
            com.google.gson.JsonElement expected = com.google.gson.JsonParser.parseString(json);
            Assertions.assertEquals(expected, converter.convertByMilvusType(target, json));
            Assertions.assertEquals(expected, converter.convertByMilvusType(target, expected));
        }
        Assertions.assertNull(converter.convertByMilvusType(target, null));
    }

    private CatalogTable vectorArrayTable() {
        return buildCatalogTable(new SeaTunnelRowType(new String[] {"colbert"},
                new SeaTunnelDataType<?>[] {ArrayType.of(ArrayType.FLOAT_ARRAY_TYPE)}));
    }

    private DescribeCollectionResp vectorArrayTarget(int capacity, int dimension) {
        DescribeCollectionResp result = buildDescribeCollectionResp();
        result.getCollectionSchema().setStructFields(Collections.singletonList(
                CreateCollectionReq.StructFieldSchema.builder().name("tokens").maxCapacity(capacity)
                        .fields(Collections.singletonList(FieldSchema.builder().name("vector")
                                .dataType(DataType.FloatVector).dimension(dimension).build())).build()));
        return result;
    }

    @Test
    void autoIdPrimaryKeyConversionRespectsTargetProperty() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"source_id"},
                        new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE});
        CatalogTable table = buildCatalogTable(rowType);
        FieldSchema id =
                FieldSchema.builder()
                        .name("id")
                        .dataType(DataType.VarChar)
                        .isPrimaryKey(true)
                        .autoID(true)
                        .maxLength(128)
                        .build();
        for (String permission : Arrays.asList(null, "false", "True")) {
            DescribeCollectionResp description =
                    DescribeCollectionResp.builder()
                            .autoID(true)
                            .primaryFieldName("id")
                            .enableDynamicField(false)
                            .collectionSchema(buildDescribeCollectionResp(id).getCollectionSchema())
                            .properties(
                                    permission == null
                                            ? null
                                            : Collections.singletonMap(
                                                    "allow_insert_auto_id", permission))
                            .build();
            JsonObject data =
                    converter.buildMilvusData(
                            table,
                            description,
                            Collections.singletonMap("source_id", "id"),
                            new SeaTunnelRow(new Object[] {"9007199254740993"}),
                            MilvusConnectorUtils.allowInsertAutoId(description));
            if ("True".equals(permission)) {
                Assertions.assertEquals("9007199254740993", data.get("id").getAsString());
            } else {
                Assertions.assertFalse(data.has("id"));
            }
            Assertions.assertFalse(data.has("source_id"));
        }
    }

    @Test
    void bulkPrimaryKeyConversionRespectsAutoIdRegardlessOfTargetProperty() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"source_id", "name"},
                        new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE, BasicType.STRING_TYPE});
        CatalogTable table = buildCatalogTable(rowType);
        for (boolean autoId : Arrays.asList(false, true)) {
            FieldSchema id =
                    FieldSchema.builder()
                            .name("id")
                            .dataType(DataType.VarChar)
                            .isPrimaryKey(true)
                            .autoID(autoId)
                            .maxLength(128)
                            .build();
            FieldSchema name =
                    FieldSchema.builder()
                            .name("name")
                            .dataType(DataType.VarChar)
                            .maxLength(128)
                            .build();
            for (String permission : Arrays.asList(null, "false", "true")) {
                DescribeCollectionResp description =
                        DescribeCollectionResp.builder()
                                .autoID(autoId)
                                .primaryFieldName("id")
                                .enableDynamicField(false)
                                .collectionSchema(
                                        buildDescribeCollectionResp(id, name).getCollectionSchema())
                                .properties(
                                        permission == null
                                                ? null
                                                : Collections.singletonMap(
                                                        "allow_insert_auto_id", permission))
                                .build();
                JsonObject data =
                        converter.buildMilvusData(
                                table,
                                description,
                                Collections.singletonMap("source_id", "id"),
                                new SeaTunnelRow(new Object[] {"9007199254740993", "alice"}),
                                false);
                if (autoId) {
                    Assertions.assertFalse(data.has("id"));
                } else {
                    Assertions.assertEquals("9007199254740993", data.get("id").getAsString());
                }
                Assertions.assertEquals("alice", data.get("name").getAsString());
                Assertions.assertFalse(data.has("source_id"));
            }
        }
    }

    // --- C1: convertBySeaTunnelType TIMESTAMP_TZ returns ISO 8601 String ---

    @Test
    public void testConvertBySeaTunnelType_TimestampTz_SqlTimestamp() {
        java.sql.Timestamp ts = java.sql.Timestamp.from(
                OffsetDateTime.of(2024, 1, 19, 11, 30, 45, 0, ZoneOffset.UTC).toInstant());
        Object result = converter.convertBySeaTunnelType(
                LocalTimeType.OFFSET_DATE_TIME_TYPE, false, ts);
        Assertions.assertInstanceOf(String.class, result);
        Assertions.assertEquals("2024-01-19T11:30:45Z", result);
    }

    @Test
    public void testConvertBySeaTunnelType_TimestampTz_OffsetDateTime() {
        OffsetDateTime odt = OffsetDateTime.of(2024, 6, 15, 8, 0, 0, 0, ZoneOffset.ofHours(8));
        Object result = converter.convertBySeaTunnelType(
                LocalTimeType.OFFSET_DATE_TIME_TYPE, false, odt);
        Assertions.assertInstanceOf(String.class, result);
        Assertions.assertEquals("2024-06-15T00:00:00Z", result);
    }

    @Test
    public void testConvertBySeaTunnelType_TimestampTz_Null() {
        Object result = converter.convertBySeaTunnelType(
                LocalTimeType.OFFSET_DATE_TIME_TYPE, false, null);
        Assertions.assertNull(result);
    }

    @Test
    public void testConvertBySeaTunnelType_TimestampTz_String() {
        Object result = converter.convertBySeaTunnelType(
                LocalTimeType.OFFSET_DATE_TIME_TYPE, false, "2024-01-19T11:30:45Z");
        Assertions.assertEquals("2024-01-19T11:30:45Z", result);
    }

    // --- convertByMilvusType Timestamptz ---

    @Test
    public void testConvertByMilvusType_Timestamptz_SqlTimestamp() {
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        java.sql.Timestamp ts = java.sql.Timestamp.from(
                OffsetDateTime.of(2024, 1, 19, 11, 30, 45, 0, ZoneOffset.UTC).toInstant());
        Object result = converter.convertByMilvusType(schema, ts);
        Assertions.assertInstanceOf(String.class, result);
        Assertions.assertEquals("2024-01-19T11:30:45Z", result);
    }

    @Test
    public void testConvertByMilvusType_Timestamptz_OffsetDateTime() {
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        OffsetDateTime odt = OffsetDateTime.of(2024, 6, 15, 8, 0, 0, 0, ZoneOffset.ofHours(8));
        Object result = converter.convertByMilvusType(schema, odt);
        Assertions.assertInstanceOf(String.class, result);
        Assertions.assertEquals("2024-06-15T00:00:00Z", result);
    }

    @Test
    public void testConvertByMilvusType_Timestamptz_StringTimestamp() {
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        Object result = converter.convertByMilvusType(schema, "2024-01-19 11:30:45");
        Assertions.assertInstanceOf(String.class, result);
        Assertions.assertTrue(result.toString().contains("2024-01-19"));
    }

    @Test
    public void testConvertByMilvusType_Timestamptz_StringIso8601() {
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        Object result = converter.convertByMilvusType(schema, "2024-01-19T11:30:45Z");
        Assertions.assertEquals("2024-01-19T11:30:45Z", result);
    }

    @Test
    public void testConvertByMilvusType_Timestamptz_Null() {
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        Object result = converter.convertByMilvusType(schema, null);
        Assertions.assertNull(result);
    }

    // --- S4: IllegalArgumentException instead of broad Exception ---

    @Test
    public void testConvertByMilvusType_Timestamptz_InvalidStringFallback() {
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        // Not a valid Timestamp.valueOf format, should fall through to return as-is
        Object result = converter.convertByMilvusType(schema, "not-a-date");
        Assertions.assertEquals("not-a-date", result);
    }

    // --- Per-field timezone handling for Timestamptz ---

    @Test
    public void testConvertByMilvusType_Timestamptz_LocalDateTime_PerFieldShanghai() {
        Map<String, ZoneId> overrides = new HashMap<>();
        overrides.put("ts", ZoneId.of("Asia/Shanghai"));
        MilvusSinkConverter shanghaiConverter = new MilvusSinkConverter(
                GeometryConverter.PASSTHROUGH, overrides);
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        LocalDateTime ldt = LocalDateTime.of(2024, 1, 19, 10, 0, 0);
        Object result = shanghaiConverter.convertByMilvusType(schema, ldt);
        // 10:00 Shanghai = 02:00 UTC
        Assertions.assertEquals("2024-01-19T02:00:00Z", result);
    }

    @Test
    public void testConvertByMilvusType_Timestamptz_LocalDateTime_PerFieldUtc() {
        Map<String, ZoneId> overrides = new HashMap<>();
        overrides.put("ts", ZoneId.of("UTC"));
        MilvusSinkConverter utcConverter = new MilvusSinkConverter(
                GeometryConverter.PASSTHROUGH, overrides);
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        LocalDateTime ldt = LocalDateTime.of(2024, 1, 19, 10, 0, 0);
        Object result = utcConverter.convertByMilvusType(schema, ldt);
        Assertions.assertEquals("2024-01-19T10:00:00Z", result);
    }

    @Test
    public void testConvertByMilvusType_Timestamptz_LocalDateTime_PerFieldUtcOffset() {
        // UTC offset format "+08:00" should work the same as IANA "Asia/Shanghai"
        Map<String, ZoneId> overrides = new HashMap<>();
        overrides.put("ts", ZoneId.of("+08:00"));
        MilvusSinkConverter offsetConverter = new MilvusSinkConverter(
                GeometryConverter.PASSTHROUGH, overrides);
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        LocalDateTime ldt = LocalDateTime.of(2024, 1, 19, 10, 0, 0);
        Object result = offsetConverter.convertByMilvusType(schema, ldt);
        // 10:00 +08:00 = 02:00 UTC
        Assertions.assertEquals("2024-01-19T02:00:00Z", result);
    }

    @Test
    public void testConvertByMilvusType_Timestamptz_LocalDateTime_NoOverrideFallsBackToSystemDefault() {
        // No per-field override → systemDefault
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        LocalDateTime ldt = LocalDateTime.of(2024, 1, 19, 10, 0, 0);
        Object result = converter.convertByMilvusType(schema, ldt);
        String expected = ldt.atZone(ZoneId.systemDefault()).toInstant().toString();
        Assertions.assertEquals(expected, result);
    }

    @Test
    public void testConvertByMilvusType_Timestamptz_MultipleFieldsDifferentZones() {
        Map<String, ZoneId> overrides = new HashMap<>();
        overrides.put("created_at", ZoneId.of("Asia/Shanghai"));
        overrides.put("updated_at", ZoneId.of("US/Eastern"));
        MilvusSinkConverter multiConverter = new MilvusSinkConverter(
                GeometryConverter.PASSTHROUGH, overrides);

        LocalDateTime ldt = LocalDateTime.of(2024, 6, 15, 12, 0, 0);

        FieldSchema createdSchema = FieldSchema.builder()
                .name("created_at").dataType(DataType.Timestamptz).build();
        Object createdResult = multiConverter.convertByMilvusType(createdSchema, ldt);
        // 12:00 Shanghai (+8) = 04:00 UTC
        Assertions.assertEquals("2024-06-15T04:00:00Z", createdResult);

        FieldSchema updatedSchema = FieldSchema.builder()
                .name("updated_at").dataType(DataType.Timestamptz).build();
        Object updatedResult = multiConverter.convertByMilvusType(updatedSchema, ldt);
        // 12:00 US/Eastern (EDT = -4 in June) = 16:00 UTC
        Assertions.assertEquals("2024-06-15T16:00:00Z", updatedResult);
    }

    @Test
    public void testFromConfig_FieldSchemaTimezone_WiredToConverter() {
        // Simulate field_schema config with timezone
        Map<String, Object> fieldEntry = new HashMap<>();
        fieldEntry.put("field_name", "event_time");
        fieldEntry.put("data_type", 26);  // Timestamptz
        fieldEntry.put("timezone", "Asia/Shanghai");

        List<Object> fieldSchemaList = new java.util.ArrayList<>();
        fieldSchemaList.add(fieldEntry);

        Map<String, Object> configMap = new HashMap<>();
        configMap.put("field_schema", fieldSchemaList);
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        MilvusSinkConverter shanghaiConverter = MilvusSinkConverter.fromConfig(config);

        FieldSchema schema = FieldSchema.builder()
                .name("event_time").dataType(DataType.Timestamptz).build();
        LocalDateTime ldt = LocalDateTime.of(2024, 1, 19, 10, 0, 0);
        Object result = shanghaiConverter.convertByMilvusType(schema, ldt);
        // 10:00 Shanghai = 02:00 UTC
        Assertions.assertEquals("2024-01-19T02:00:00Z", result);
    }

    @Test
    public void testConvertByMilvusType_Timestamptz_String_WithOverrideUsesConfiguredTz() {
        // String input + per-field timezone → parse as naive wall-clock, apply configured tz
        Map<String, ZoneId> overrides = new HashMap<>();
        overrides.put("ts", ZoneId.of("Asia/Shanghai"));
        MilvusSinkConverter shanghaiConverter = new MilvusSinkConverter(
                GeometryConverter.PASSTHROUGH, overrides);
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        Object result = shanghaiConverter.convertByMilvusType(schema, "2024-01-19 10:00:00");
        // 10:00 Shanghai = 02:00 UTC
        Assertions.assertEquals("2024-01-19T02:00:00Z", result);
    }

    @Test
    public void testConvertByMilvusType_Timestamptz_String_WithoutOverrideUsesOriginalBehavior() {
        // String input + no per-field timezone → original Timestamp.valueOf behavior
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        Object result = converter.convertByMilvusType(schema, "2024-01-19 10:00:00");
        Assertions.assertInstanceOf(String.class, result);
        Assertions.assertTrue(result.toString().contains("2024-01-19"));
    }

    @Test
    public void testConvertByMilvusType_Timestamptz_String_Iso8601PassedThrough() {
        // ISO 8601 with offset — should pass through even with per-field timezone
        Map<String, ZoneId> overrides = new HashMap<>();
        overrides.put("ts", ZoneId.of("Asia/Shanghai"));
        MilvusSinkConverter shanghaiConverter = new MilvusSinkConverter(
                GeometryConverter.PASSTHROUGH, overrides);
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        Object result = shanghaiConverter.convertByMilvusType(schema, "2024-01-19T10:00:00Z");
        // Already has offset Z — LocalDateTime.parse fails, falls through as-is
        Assertions.assertEquals("2024-01-19T10:00:00Z", result);
    }

    @Test
    public void testConvertByMilvusType_Timestamptz_OffsetDateTime_IgnoresPerFieldTimezone() {
        // OffsetDateTime already carries offset — per-field timezone must NOT affect it
        Map<String, ZoneId> overrides = new HashMap<>();
        overrides.put("ts", ZoneId.of("Asia/Shanghai"));
        MilvusSinkConverter shanghaiConverter = new MilvusSinkConverter(
                GeometryConverter.PASSTHROUGH, overrides);
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        OffsetDateTime odt = OffsetDateTime.of(2024, 1, 19, 10, 0, 0, 0, ZoneOffset.ofHours(5));
        Object result = shanghaiConverter.convertByMilvusType(schema, odt);
        // 10:00+05 = 05:00 UTC, regardless of per-field timezone setting
        Assertions.assertEquals("2024-01-19T05:00:00Z", result);
    }

    @Test
    public void testConvertBySeaTunnelType_TimestampTz_LocalDateTime_UsesSystemDefault() {
        // convertBySeaTunnelType has no field name, always uses systemDefault
        LocalDateTime ldt = LocalDateTime.of(2024, 1, 19, 10, 0, 0);
        Object result = converter.convertBySeaTunnelType(
                LocalTimeType.OFFSET_DATE_TIME_TYPE, false, ldt);
        Assertions.assertInstanceOf(String.class, result);
        String expected = ldt.atZone(ZoneId.systemDefault()).toInstant().toString();
        Assertions.assertEquals(expected, result);
    }

    // --- Consistency: both paths return same type for same input ---

    @Test
    public void testTimestampTz_BothPaths_ReturnString() {
        java.sql.Timestamp ts = java.sql.Timestamp.from(
                OffsetDateTime.of(2024, 1, 19, 11, 30, 45, 0, ZoneOffset.UTC).toInstant());

        Object seaTunnelResult = converter.convertBySeaTunnelType(
                LocalTimeType.OFFSET_DATE_TIME_TYPE, false, ts);
        FieldSchema schema = FieldSchema.builder()
                .name("ts").dataType(DataType.Timestamptz).build();
        Object milvusResult = converter.convertByMilvusType(schema, ts);

        Assertions.assertInstanceOf(String.class, seaTunnelResult);
        Assertions.assertInstanceOf(String.class, milvusResult);
        Assertions.assertEquals(seaTunnelResult, milvusResult);
    }

    // --- ROW containing TIMESTAMP_TZ sub-field ---

    @Test
    public void testConvertBySeaTunnelType_Row_WithTimestampTzSubField() {
        // Build a ROW type: { name: STRING, event_time: TIMESTAMP_TZ }
        SeaTunnelRowType rowType = new SeaTunnelRowType(
                new String[]{"name", "event_time"},
                new SeaTunnelDataType<?>[]{BasicType.STRING_TYPE, LocalTimeType.OFFSET_DATE_TIME_TYPE}
        );

        java.sql.Timestamp ts = java.sql.Timestamp.from(
                OffsetDateTime.of(2024, 1, 19, 11, 30, 45, 0, ZoneOffset.UTC).toInstant());
        SeaTunnelRow row = new SeaTunnelRow(new Object[]{"test_event", ts});

        Object result = converter.convertBySeaTunnelType(rowType, false, row);

        // Should return a JsonObject
        Assertions.assertInstanceOf(JsonObject.class, result);
        JsonObject json = (JsonObject) result;

        // name should be a string
        Assertions.assertEquals("test_event", json.get("name").getAsString());

        // event_time should be an ISO 8601 string, NOT a number
        Assertions.assertTrue(json.get("event_time").getAsJsonPrimitive().isString(),
                "TIMESTAMP_TZ sub-field in ROW should be serialized as String, not Number");
        Assertions.assertEquals("2024-01-19T11:30:45Z", json.get("event_time").getAsString());
    }

    @Test
    public void testConvertBySeaTunnelType_Row_WithTimestampTzSubField_MultipleTimezones() {
        SeaTunnelRowType rowType = new SeaTunnelRowType(
                new String[]{"name", "event_time", "created_at"},
                new SeaTunnelDataType<?>[]{
                        BasicType.STRING_TYPE,
                        LocalTimeType.OFFSET_DATE_TIME_TYPE,
                        LocalTimeType.OFFSET_DATE_TIME_TYPE
                }
        );

        // event_time: Shanghai +08:00 -> should convert to UTC
        java.sql.Timestamp shanghaiTs = java.sql.Timestamp.from(
                OffsetDateTime.of(2024, 6, 15, 8, 0, 0, 0, ZoneOffset.ofHours(8)).toInstant());
        // created_at: New York -05:00 -> should convert to UTC
        java.sql.Timestamp nyTs = java.sql.Timestamp.from(
                OffsetDateTime.of(2024, 3, 10, 14, 30, 0, 0, ZoneOffset.ofHours(-5)).toInstant());

        SeaTunnelRow row = new SeaTunnelRow(new Object[]{"multi_tz", shanghaiTs, nyTs});

        Object result = converter.convertBySeaTunnelType(rowType, false, row);
        JsonObject json = (JsonObject) result;

        // Shanghai 08:00+08 = 00:00 UTC
        Assertions.assertTrue(json.get("event_time").getAsJsonPrimitive().isString());
        Assertions.assertEquals("2024-06-15T00:00:00Z", json.get("event_time").getAsString());

        // New York 14:30-05 = 19:30 UTC
        Assertions.assertTrue(json.get("created_at").getAsJsonPrimitive().isString());
        Assertions.assertEquals("2024-03-10T19:30:00Z", json.get("created_at").getAsString());
    }

    @Test
    public void testConvertBySeaTunnelType_Row_WithNullTimestampTzSubField() {
        SeaTunnelRowType rowType = new SeaTunnelRowType(
                new String[]{"name", "event_time"},
                new SeaTunnelDataType<?>[]{BasicType.STRING_TYPE, LocalTimeType.OFFSET_DATE_TIME_TYPE}
        );

        SeaTunnelRow row = new SeaTunnelRow(new Object[]{"null_time", null});

        Object result = converter.convertBySeaTunnelType(rowType, false, row);
        JsonObject json = (JsonObject) result;

        Assertions.assertEquals("null_time", json.get("name").getAsString());
        // null sub-field should be serialized as JsonNull
        Assertions.assertTrue(json.get("event_time").isJsonNull());
    }
    // --- JSON target fields keep JsonElement semantics ---

    @Test
    public void testConvertByMilvusType_JSON_FromJsonObject() {
        FieldSchema schema = FieldSchema.builder()
                .name("meta").dataType(DataType.JSON).build();
        JsonObject input = new JsonObject();
        input.addProperty("key", "value");
        Object result = converter.convertByMilvusType(schema, input);
        Assertions.assertInstanceOf(JsonObject.class, result);
        Assertions.assertEquals("value", ((JsonObject) result).get("key").getAsString());
    }

    @Test
    public void testConvertByMilvusType_JSON_FromJsonPrimitiveString() {
        FieldSchema schema = FieldSchema.builder()
                .name("metadata").dataType(DataType.JSON).build();
        JsonPrimitive input = new JsonPrimitive("hello");

        Object result = converter.convertByMilvusType(schema, input);

        Assertions.assertInstanceOf(JsonPrimitive.class, result);
        Assertions.assertEquals("hello", ((JsonPrimitive) result).getAsString());
    }

    @Test
    public void testBuildMilvusData_MetadataFieldConvertedByTargetSchema() {
        SeaTunnelRowType rowType = new SeaTunnelRowType(
                new String[]{MilvusConstants.MILVUS_INTERNAL_DYNAMIC_FIELD},
                new SeaTunnelDataType<?>[]{BasicType.STRING_TYPE});
        CatalogTable catalogTable =
                buildCatalogTable(
                        rowType,
                        Collections.singletonMap(
                                MilvusConstants.MILVUS_INTERNAL_DYNAMIC_FIELD,
                                metadataOptions()));

        JsonObject metadata = new JsonObject();
        metadata.addProperty("store_id", 100001);
        metadata.addProperty("msid", "MSID-A001");
        SeaTunnelRow row = new SeaTunnelRow(new Object[]{metadata.toString()});

        DescribeCollectionResp describeCollectionResp = buildDescribeCollectionResp(
                FieldSchema.builder()
                        .name("store_id")
                        .dataType(DataType.VarChar)
                        .maxLength(200)
                        .build(),
                FieldSchema.builder()
                        .name("milvus_msid")
                        .dataType(DataType.VarChar)
                        .maxLength(200)
                        .build());
        Map<String, String> fieldMap = new HashMap<>();
        fieldMap.put("store_id", "store_id");
        fieldMap.put("msid", "milvus_msid");

        JsonObject data = converter.buildMilvusData(
                catalogTable, describeCollectionResp, fieldMap, row, false);

        Assertions.assertTrue(data.get("store_id").getAsJsonPrimitive().isString());
        Assertions.assertEquals("100001", data.get("store_id").getAsString());
        Assertions.assertFalse(data.has("msid"));
        Assertions.assertTrue(data.get("milvus_msid").getAsJsonPrimitive().isString());
        Assertions.assertEquals("MSID-A001", data.get("milvus_msid").getAsString());
    }

    @Test
    public void testBuildMilvusData_InternalMetaNameWithoutOptionIsDynamicField() {
        SeaTunnelRowType rowType = new SeaTunnelRowType(
                new String[]{MilvusConstants.MILVUS_INTERNAL_DYNAMIC_FIELD},
                new SeaTunnelDataType<?>[]{BasicType.STRING_TYPE});
        CatalogTable catalogTable = buildCatalogTable(rowType);

        JsonObject metadata = new JsonObject();
        metadata.addProperty("dynamic_key", "dynamic-value");
        SeaTunnelRow row = new SeaTunnelRow(new Object[]{metadata.toString()});

        JsonObject data =
                converter.buildMilvusData(
                        catalogTable, buildDescribeCollectionResp(), new HashMap<>(), row, false);

        Assertions.assertEquals("dynamic-value", data.get("dynamic_key").getAsString());
        Assertions.assertFalse(data.has(MilvusConstants.MILVUS_INTERNAL_DYNAMIC_FIELD));
    }

    @Test
    public void testBuildMilvusData_MetadataArrayPassedThrough() {
        SeaTunnelRowType rowType = new SeaTunnelRowType(
                new String[]{CommonOptions.METADATA.getName()},
                new SeaTunnelDataType<?>[]{BasicType.STRING_TYPE});
        CatalogTable catalogTable =
                buildCatalogTable(
                        rowType,
                        Collections.singletonMap(
                                CommonOptions.METADATA.getName(), metadataOptions()));

        JsonArray tags = new JsonArray();
        tags.add(100001);
        tags.add("MSID-A001");
        JsonObject metadata = new JsonObject();
        metadata.add("tags", tags);
        SeaTunnelRow row = new SeaTunnelRow(new Object[]{metadata.toString()});

        DescribeCollectionResp describeCollectionResp = buildDescribeCollectionResp(
                FieldSchema.builder()
                        .name("tags")
                        .dataType(DataType.Array)
                        .elementType(DataType.VarChar)
                        .maxCapacity(10)
                        .maxLength(200)
                        .build());
        Map<String, String> fieldMap = new HashMap<>();
        fieldMap.put("tags", "tags");

        JsonObject data = converter.buildMilvusData(
                catalogTable, describeCollectionResp, fieldMap, row, false);

        JsonArray result = data.getAsJsonArray("tags");
        Assertions.assertTrue(result.get(0).getAsJsonPrimitive().isNumber());
        Assertions.assertEquals(100001, result.get(0).getAsInt());
        Assertions.assertTrue(result.get(1).getAsJsonPrimitive().isString());
        Assertions.assertEquals("MSID-A001", result.get(1).getAsString());
    }

    @Test
    public void testBuildMilvusData_LegacyMetadataNameWithoutOptionIsDynamicWhenNoTargetField() {
        SeaTunnelRowType rowType = new SeaTunnelRowType(
                new String[]{CommonOptions.METADATA.getName()},
                new SeaTunnelDataType<?>[]{BasicType.STRING_TYPE});
        CatalogTable catalogTable = buildCatalogTable(rowType);

        JsonObject metadata = new JsonObject();
        metadata.addProperty("legacy_key", "legacy-value");
        SeaTunnelRow row = new SeaTunnelRow(new Object[]{metadata.toString()});

        JsonObject data =
                converter.buildMilvusData(
                        catalogTable, buildDescribeCollectionResp(), new HashMap<>(), row, false);

        Assertions.assertEquals("legacy-value", data.get("legacy_key").getAsString());
        Assertions.assertFalse(data.has(CommonOptions.METADATA.getName()));
    }

    @Test
    public void testBuildMilvusData_MetadataNameWithoutOptionKeepsLegacyDynamicSemantics() {
        SeaTunnelRowType rowType = new SeaTunnelRowType(
                new String[]{CommonOptions.METADATA.getName()},
                new SeaTunnelDataType<?>[]{BasicType.STRING_TYPE});
        CatalogTable catalogTable = buildCatalogTable(rowType);
        JsonObject metadata = new JsonObject();
        metadata.addProperty("legacy_key", "legacy-value");
        SeaTunnelRow row = new SeaTunnelRow(new Object[]{metadata.toString()});

        DescribeCollectionResp describeCollectionResp =
                buildDescribeCollectionResp(
                        FieldSchema.builder()
                                .name(CommonOptions.METADATA.getName())
                                .dataType(DataType.VarChar)
                                .maxLength(200)
                                .build());

        JsonObject data =
                converter.buildMilvusData(
                        catalogTable, describeCollectionResp, new HashMap<>(), row, false);

        Assertions.assertEquals("legacy-value", data.get("legacy_key").getAsString());
        Assertions.assertFalse(data.has(CommonOptions.METADATA.getName()));
    }

    // --- Geometry: most VTS source connectors emit Geometry as String. Milvus CDC
    //     can emit raw WKB bytes, so the sink must parse ByteBuffer values before
    //     handing data to the Milvus SDK.

    @Test
    public void testConvertByMilvusType_Geometry_StringWkt() {
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        Object result = converter.convertByMilvusType(schema, "POINT (1 2)");
        Assertions.assertEquals("POINT (1 2)", result);
    }

    @Test
    public void testConvertByMilvusType_Geometry_String3DWktPassthrough() {
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        Object result = converter.convertByMilvusType(schema, "POINT Z (1 2 3)");
        Assertions.assertEquals("POINT Z (1 2 3)", result);
    }

    @Test
    public void testConvertByMilvusType_Geometry_NullStaysNull() {
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        Assertions.assertNull(converter.convertByMilvusType(schema, null));
    }

    @Test
    public void testConvertByMilvusType_Geometry_ByteBufferWkbParsesToWkt() {
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        byte[] wkb = hexToBytes("0101000000000000000000F03F000000000000F03F");

        Object result = converter.convertByMilvusType(schema, ByteBuffer.wrap(wkb));

        Assertions.assertEquals("POINT (1 1)", result);
    }

    @Test
    public void testBuildMilvusData_Geometry_ByteBufferWkbDoesNotSerializeByteBuffer() {
        SeaTunnelRowType rowType = new SeaTunnelRowType(
                new String[]{"loc"},
                new SeaTunnelDataType<?>[]{GeometryType.GEOMETRY_TYPE});
        CatalogTable catalogTable = buildCatalogTable(rowType);
        DescribeCollectionResp describeCollectionResp = buildDescribeCollectionResp(
                FieldSchema.builder()
                        .name("loc")
                        .dataType(DataType.Geometry)
                        .build());
        byte[] wkb = hexToBytes("0101000000000000000000F03F000000000000F03F");

        JsonObject data = converter.buildMilvusData(
                catalogTable,
                describeCollectionResp,
                new HashMap<>(),
                new SeaTunnelRow(new Object[]{ByteBuffer.wrap(wkb)}), false);

        Assertions.assertEquals("POINT (1 1)", data.get("loc").getAsString());
    }

    @Test
    public void testConvertByMilvusType_Geometry_PassthroughReturnsAnyValueAsIs() {
        // The core PASSTHROUGH contract: whatever arrives, goes out unchanged.
        // Matches the original connector behavior (literal `return value;`)
        // before any geometry conversion code was added.
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        HashMap<String, Object> map = new HashMap<>();
        map.put("k", "v");
        Assertions.assertSame(map, converter.convertByMilvusType(schema, map));
        Assertions.assertEquals(42, converter.convertByMilvusType(schema, 42));
        Assertions.assertEquals("   not trimmed   ",
                converter.convertByMilvusType(schema, "   not trimmed   "));
    }

    @Test
    public void testConvertByMilvusType_Geometry_ParseMode_UnsupportedTypeThrows() {
        // Under PARSE mode, non-String values are rejected loudly.
        MilvusSinkConverter parseConverter = parseConverterWith(GeometryConverter.CoordinateOrder.LAT_LON);
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        Assertions.assertThrows(MilvusConnectorException.class,
                () -> parseConverter.convertByMilvusType(schema, new HashMap<String, Object>()));
        Assertions.assertThrows(MilvusConnectorException.class,
                () -> parseConverter.convertByMilvusType(schema, 42));
    }

    @Test
    public void testConvertBySeaTunnelType_Geometry_StringWkt() {
        Object result = converter.convertBySeaTunnelType(
                GeometryType.GEOMETRY_TYPE, false, "POINT (1 2)");
        Assertions.assertEquals("POINT (1 2)", result);
    }

    @Test
    public void testConvertBySeaTunnelType_Geometry_PassthroughReturnsAnyValueAsIs() {
        HashMap<String, Object> map = new HashMap<>();
        Assertions.assertSame(map, converter.convertBySeaTunnelType(
                GeometryType.GEOMETRY_TYPE, false, map));
    }

    @Test
    public void testConvertBySeaTunnelType_Geometry_ParseMode_UnsupportedTypeThrows() {
        MilvusSinkConverter parseConverter = parseConverterWith(GeometryConverter.CoordinateOrder.LAT_LON);
        Assertions.assertThrows(MilvusConnectorException.class,
                () -> parseConverter.convertBySeaTunnelType(
                        GeometryType.GEOMETRY_TYPE, false, new HashMap<String, Object>()));
    }

    // --- Geometry coordinate-string ordering: configurable per converter instance ---
    //
    // All "lat,lon" / "lon,lat" tests below require PARSE mode — bare numeric
    // strings are only interpreted in PARSE mode. The default no-arg
    // MilvusSinkConverter (PASSTHROUGH mode) would pass them to Milvus
    // unchanged, where Milvus would reject them as malformed WKT.

    private static MilvusSinkConverter parseConverterWith(GeometryConverter.CoordinateOrder order) {
        return new MilvusSinkConverter(new GeometryConverter(GeometryConverter.ConvertMode.PARSE, order));
    }

    @Test
    public void testGeometry_DefaultParseOrder_LatLon() {
        // PARSE mode + default LAT_LON order (Elasticsearch convention)
        MilvusSinkConverter parseConverter = parseConverterWith(GeometryConverter.CoordinateOrder.LAT_LON);
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        // "31.23,121.47" → lat=31.23, lon=121.47 → POINT (lon lat)
        Object result = parseConverter.convertByMilvusType(schema, "31.23,121.47");
        Assertions.assertEquals("POINT (121.47 31.23)", result);
    }

    @Test
    public void testGeometry_LonLatOrder_OptIn() {
        // Opt-in lon,lat ordering (e.g. for PostgreSQL text point sources)
        MilvusSinkConverter lonLatConverter = parseConverterWith(GeometryConverter.CoordinateOrder.LON_LAT);
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        // "121.47,31.23" → lon=121.47, lat=31.23 → POINT (lon lat)
        Object result = lonLatConverter.convertByMilvusType(schema, "121.47,31.23");
        Assertions.assertEquals("POINT (121.47 31.23)", result);
    }

    @Test
    public void testGeometry_OrderAffectsBareStringOnly() {
        // Same input under different orders → opposite coordinates,
        // proving the option is plumbed all the way through
        MilvusSinkConverter latLon = parseConverterWith(GeometryConverter.CoordinateOrder.LAT_LON);
        MilvusSinkConverter lonLat = parseConverterWith(GeometryConverter.CoordinateOrder.LON_LAT);
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        Assertions.assertEquals("POINT (20 10)", latLon.convertByMilvusType(schema, "10,20"));
        Assertions.assertEquals("POINT (10 20)", lonLat.convertByMilvusType(schema, "10,20"));
    }

    @Test
    public void testGeometry_OrderDoesNotAffectWkt() {
        // WKT is unambiguous and pass-through — order option must NOT touch it
        MilvusSinkConverter lonLat = parseConverterWith(GeometryConverter.CoordinateOrder.LON_LAT);
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        Assertions.assertEquals("POINT (10 20)", lonLat.convertByMilvusType(schema, "POINT (10 20)"));
    }

    @Test
    public void testGeometry_OrderDoesNotAffectGeoJson() {
        // GeoJSON has its own canonical order ([lon,lat]) — option must not touch it
        MilvusSinkConverter latLon = parseConverterWith(GeometryConverter.CoordinateOrder.LAT_LON);
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        // GeoJSON [10,20] is always (lon=10, lat=20)
        Object result = latLon.convertByMilvusType(schema,
                "{\"type\":\"Point\",\"coordinates\":[10,20]}");
        Assertions.assertEquals("POINT (10 20)", result);
    }

    // --- ConvertMode: production default is PASSTHROUGH ---

    @Test
    public void testGeometry_DefaultMode_IsPassthrough() {
        // The no-arg MilvusSinkConverter() must use PASSTHROUGH mode so that
        // existing Milvus → Milvus configs continue to work without any change.
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        // GeoJSON-shaped string in PASSTHROUGH mode is NOT converted — it
        // flows to the destination unchanged. Proves the no-arg converter
        // is not running the parse logic.
        String geoJson = "{\"type\":\"Point\",\"coordinates\":[1,2]}";
        Object result = converter.convertByMilvusType(schema, geoJson);
        Assertions.assertEquals(geoJson, result,
                "Default no-arg converter must be PASSTHROUGH (input returned unchanged)");
    }

    @Test
    public void testGeometry_PassthroughMode_DoesNotStripSrid() {
        // EWKT SRID prefix is NOT stripped in PASSTHROUGH — Milvus would reject
        // this input, but VTS hands it over byte-for-byte. The point of the
        // test is to lock in the "zero processing" contract.
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        String ewkt = "SRID=4326;POINT(1 2)";
        Object result = converter.convertByMilvusType(schema, ewkt);
        Assertions.assertEquals(ewkt, result,
                "PASSTHROUGH must not strip SRID — that's a PARSE-mode behavior");
    }

    @Test
    public void testGeometry_ParseMode_DoesStripSrid() {
        // The exact same input under PARSE mode strips the SRID prefix.
        MilvusSinkConverter parseConverter = parseConverterWith(GeometryConverter.CoordinateOrder.LAT_LON);
        FieldSchema schema = FieldSchema.builder()
                .name("loc").dataType(DataType.Geometry).build();
        Object result = parseConverter.convertByMilvusType(schema, "SRID=4326;POINT(1 2)");
        Assertions.assertEquals("POINT(1 2)", result);
    }

    // --- FloatVector from Double[] input ---

    @Test
    @SuppressWarnings("unchecked")
    public void testConvertByMilvusType_FloatVector_FromDoubleArray() {
        FieldSchema schema = FieldSchema.builder()
                .name("embedding").dataType(DataType.FloatVector).dimension(4).build();
        Double[] input = new Double[]{1.0, 2.5, 3.7, 4.2};
        Object result = converter.convertByMilvusType(schema, input);
        Assertions.assertInstanceOf(List.class, result);
        List<Float> floatList = (List<Float>) result;
        Assertions.assertEquals(4, floatList.size());
        Assertions.assertEquals(1.0f, floatList.get(0));
        Assertions.assertEquals(2.5f, floatList.get(1));
        Assertions.assertEquals(3.7f, floatList.get(2));
        Assertions.assertEquals(4.2f, floatList.get(3));
    }

    @Test
    void booleanConversionSupportsNativeAndCaseInsensitiveStringsInBothTypePaths() {
        FieldSchema field = FieldSchema.builder().name("enabled").dataType(DataType.Bool).build();
        for (Object value :
                Arrays.asList(true, false, "true", "false", "TRUE", "FALSE", "TrUe", "FaLsE")) {
            boolean expected = "true".equalsIgnoreCase(value.toString());
            Assertions.assertEquals(expected, converter.convertByMilvusType(field, value));
            Assertions.assertEquals(
                    expected,
                    converter.convertBySeaTunnelType(BasicType.BOOLEAN_TYPE, false, value));
        }
        for (Object value :
                Arrays.asList(
                        "",
                        "invalid",
                        "yes",
                        "no",
                        "on",
                        "off",
                        "1",
                        "0",
                        " true ",
                        "null",
                        1,
                        0,
                        -1,
                        1.0,
                        Collections.emptyMap(),
                        new Object() {
                            public String toString() {
                                return "true";
                            }
                        })) {
            MilvusConnectorException error =
                    Assertions.assertThrows(
                            MilvusConnectorException.class,
                            () -> converter.convertByMilvusType(field, value));
            Assertions.assertTrue(error.getMessage().contains("enabled"));
            Assertions.assertThrows(
                    MilvusConnectorException.class,
                    () -> converter.convertBySeaTunnelType(BasicType.BOOLEAN_TYPE, false, value));
        }
        Assertions.assertNull(
                converter.convertBySeaTunnelType(BasicType.BOOLEAN_TYPE, false, null));
    }

    @Test
    void nestedRowBooleanUsesTheSameConversionContract() {
        SeaTunnelRowType rowType =
                new SeaTunnelRowType(
                        new String[] {"enabled"},
                        new SeaTunnelDataType<?>[] {BasicType.BOOLEAN_TYPE});
        for (Object value : Arrays.asList(null, true, false, "TRUE", "False")) {
            JsonObject row =
                    (JsonObject)
                            converter.convertBySeaTunnelType(
                                    rowType, false, new SeaTunnelRow(new Object[] {value}));
            if (value == null) {
                Assertions.assertTrue(row.get("enabled").isJsonNull());
            } else {
                Assertions.assertEquals(
                        "true".equalsIgnoreCase(value.toString()),
                        row.get("enabled").getAsBoolean());
            }
        }
        Assertions.assertThrows(
                MilvusConnectorException.class,
                () ->
                        converter.convertBySeaTunnelType(
                                rowType, false, new SeaTunnelRow(new Object[] {"invalid"})));
    }

    @Test
    void booleanPhysicalFieldsRespectMappingsAndPreserveNullForTargetValidation() {
        CatalogTable table =
                buildCatalogTable(
                        new SeaTunnelRowType(
                                new String[] {"source_enabled"},
                                new SeaTunnelDataType<?>[] {BasicType.BOOLEAN_TYPE}));
        for (boolean nullable : Arrays.asList(true, false)) {
            for (Boolean defaultValue : Arrays.asList(null, true, false)) {
                FieldSchema field =
                        FieldSchema.builder()
                                .name("enabled")
                                .dataType(DataType.Bool)
                                .isNullable(nullable)
                                .defaultValue(defaultValue)
                                .build();
                for (Object value : Arrays.asList(null, true, false, "TRUE", "False")) {
                    JsonObject row =
                            converter.buildMilvusData(
                                    table,
                                    buildDescribeCollectionResp(field),
                                    Collections.singletonMap("source_enabled", "enabled"),
                                    new SeaTunnelRow(new Object[] {value}),
                                    false);
                    Assertions.assertFalse(row.has("source_enabled"));
                    if (value == null) {
                        Assertions.assertTrue(row.get("enabled").isJsonNull());
                    } else {
                        Assertions.assertEquals(
                                "true".equalsIgnoreCase(value.toString()),
                                row.get("enabled").getAsBoolean());
                    }
                }
                Assertions.assertThrows(
                        MilvusConnectorException.class,
                        () ->
                                converter.buildMilvusData(
                                        table,
                                        buildDescribeCollectionResp(field),
                                        Collections.singletonMap("source_enabled", "enabled"),
                                        new SeaTunnelRow(new Object[] {"invalid"}),
                                        false));
            }
        }
    }

    @Test
    void metadataBooleanPromotionValidatesOnlyMappedFixedFields() {
        CatalogTable table =
                buildCatalogTable(
                        new SeaTunnelRowType(
                                new String[] {"metadata"},
                                new SeaTunnelDataType<?>[] {BasicType.STRING_TYPE}),
                        Collections.singletonMap("metadata", metadataOptions()));
        FieldSchema field =
                FieldSchema.builder()
                        .name("enabled")
                        .dataType(DataType.Bool)
                        .isNullable(true)
                        .build();
        Map<String, String> mapping = Collections.singletonMap("source_enabled", "enabled");
        for (String value : Arrays.asList("true", "false", "\"TRUE\"", "\"FaLsE\"", "null")) {
            JsonObject row =
                    converter.buildMilvusData(
                            table,
                            buildDescribeCollectionResp(field),
                            mapping,
                            new SeaTunnelRow(new Object[] {"{\"source_enabled\":" + value + "}"}),
                            false);
            if ("null".equals(value)) {
                Assertions.assertTrue(row.get("enabled").isJsonNull());
            } else {
                Assertions.assertTrue(row.getAsJsonPrimitive("enabled").isBoolean());
                Assertions.assertEquals(
                        value.toLowerCase().contains("true"), row.get("enabled").getAsBoolean());
            }
        }
        for (String value : Arrays.asList("\"invalid\"", "\"\"", "1", "0", "{}")) {
            Assertions.assertThrows(
                    MilvusConnectorException.class,
                    () ->
                            converter.buildMilvusData(
                                    table,
                                    buildDescribeCollectionResp(field),
                                    mapping,
                                    new SeaTunnelRow(
                                            new Object[] {"{\"source_enabled\":" + value + "}"}),
                                    false));
        }
        String dynamic =
                "{\"text\":\"invalid\",\"string_bool\":\"TRUE\",\"number\":1,\"bool\":true,\"empty\":null}";
        JsonObject row =
                converter.buildMilvusData(
                        table,
                        buildDescribeCollectionResp(field),
                        mapping,
                        new SeaTunnelRow(new Object[] {dynamic}),
                        false);
        Assertions.assertFalse(row.has("enabled"));
        Assertions.assertEquals("invalid", row.get("text").getAsString());
        Assertions.assertTrue(row.getAsJsonPrimitive("string_bool").isString());
        Assertions.assertTrue(row.getAsJsonPrimitive("number").isNumber());
        Assertions.assertTrue(row.getAsJsonPrimitive("bool").isBoolean());
        Assertions.assertTrue(row.get("empty").isJsonNull());
    }

    private static CatalogTable buildCatalogTable(SeaTunnelRowType rowType) {
        return buildCatalogTable(rowType, Collections.emptyMap());
    }

    private static CatalogTable buildCatalogTable(
            SeaTunnelRowType rowType, Map<String, Map<String, Object>> columnOptions) {
        TableSchema.Builder schemaBuilder = TableSchema.builder();
        String[] fieldNames = rowType.getFieldNames();
        for (int i = 0; i < fieldNames.length; i++) {
            schemaBuilder.column(
                    PhysicalColumn.builder()
                            .name(fieldNames[i])
                            .dataType(rowType.getFieldType(i))
                            .nullable(true)
                            .options(columnOptions.get(fieldNames[i]))
                            .build());
        }
        return CatalogTable.of(
                TableIdentifier.of("test", TablePath.of("default", "test_collection")),
                schemaBuilder.build(),
                new HashMap<>(),
                new ArrayList<>(),
                "");
    }

    private static DescribeCollectionResp buildDescribeCollectionResp(FieldSchema... fields) {
        CreateCollectionReq.CollectionSchema schema = CreateCollectionReq.CollectionSchema.builder()
                .enableDynamicField(true)
                .fieldSchemaList(Arrays.asList(fields))
                .functionList(new ArrayList<>())
                .build();
        return DescribeCollectionResp.builder()
                .collectionName("test_collection")
                .primaryFieldName("id")
                .enableDynamicField(true)
                .autoID(false)
                .collectionSchema(schema)
                .build();
    }

    private static Map<String, Object> metadataOptions() {
        Map<String, Object> options = new HashMap<>();
        options.put(CommonOptions.METADATA.getName(), true);
        return options;
    }

    private static byte[] hexToBytes(String hex) {
        int len = hex.length();
        byte[] out = new byte[len / 2];
        for (int i = 0; i < len; i += 2) {
            out[i / 2] = (byte) Integer.parseInt(hex.substring(i, i + 2), 16);
        }
        return out;
    }
}
