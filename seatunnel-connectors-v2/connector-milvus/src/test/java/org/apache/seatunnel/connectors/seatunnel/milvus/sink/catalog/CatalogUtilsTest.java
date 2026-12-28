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

package org.apache.seatunnel.connectors.seatunnel.milvus.sink.catalog;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.ToNumberPolicy;
import com.google.gson.reflect.TypeToken;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.common.DataType;
import io.milvus.v2.common.IndexParam;
import io.milvus.v2.utils.SchemaUtils;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.index.request.CreateIndexReq;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableIdentifier;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import org.apache.seatunnel.api.table.type.CommonOptions;
import org.apache.seatunnel.api.table.type.VectorType;
import org.apache.seatunnel.connectors.seatunnel.milvus.common.MilvusConstants;
import org.apache.seatunnel.connectors.seatunnel.milvus.exception.MilvusConnectorException;
import org.apache.seatunnel.connectors.seatunnel.milvus.sink.utils.MilvusSchemaConverter;
import org.apache.seatunnel.connectors.seatunnel.milvus.source.utils.MilvusSourceConverter;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class CatalogUtilsTest {

    private CatalogUtils catalogUtils;
    private final Gson gson = new GsonBuilder().setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();
    private final Type extraParamsType = new TypeToken<Map<String, Object>>() {}.getType();

    @BeforeEach
    void setUp() {
        // Create CatalogUtils with null client and empty config (no field_schema)
        ReadonlyConfig config = ReadonlyConfig.fromMap(new HashMap<>());
        catalogUtils = new CatalogUtils(null, config);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preservesNestedArrayStructSchemaThroughSourceMetadata(boolean nullable) {
        CreateCollectionReq.StructFieldSchema original = CreateCollectionReq.StructFieldSchema.builder()
                .name("objects").maxCapacity(16).nullable(nullable)
                .fields(Arrays.asList(
                        CreateCollectionReq.FieldSchema.builder().name("embedding")
                                .dataType(DataType.FloatVector).dimension(4).isNullable(true).build(),
                        CreateCollectionReq.FieldSchema.builder().name("bounding_box")
                                .dataType(DataType.Array).elementType(DataType.Float)
                                .maxCapacity(4).isNullable(true).elementNullable(true).build(),
                        CreateCollectionReq.FieldSchema.builder().name("tags")
                                .dataType(DataType.Array).elementType(DataType.VarChar)
                                .maxCapacity(8).maxLength(64).isNullable(true).elementNullable(true).build()))
                .build();
        // Start from a server description, using the unmodified SDK's struct normalization.
        CreateCollectionReq.StructFieldSchema described = SchemaUtils
                .convertFromGrpcStructFieldSchema(SchemaUtils.convertToGrpcStructFieldSchema(original));
        PhysicalColumn column = MilvusSourceConverter.convertStructFieldToColumn(described);
        MilvusClientV2 client = Mockito.mock(MilvusClientV2.class);
        Map<String, Object> config = new HashMap<>();
        Map<String, Object> id = new HashMap<>();
        id.put("field_name", "id");
        id.put("data_type", DataType.Int64.getCode());
        id.put("is_primary_key", true);
        config.put("field_schema", Collections.singletonList(id));
        config.put("struct_fields", Collections.singletonList("objects"));
        new CatalogUtils(client, ReadonlyConfig.fromMap(config)).createTableInternal(
                TablePath.of("default", "target"), buildCatalogTable(Collections.singletonList(column), new HashMap<>()));
        ArgumentCaptor<CreateCollectionReq> captor = ArgumentCaptor.forClass(CreateCollectionReq.class);
        Mockito.verify(client).createCollection(captor.capture());
        CreateCollectionReq.StructFieldSchema actual = captor.getValue().getCollectionSchema().getStructFields().get(0);
        Assertions.assertEquals(nullable, column.isNullable());
        Assertions.assertEquals(SchemaUtils.convertToGrpcStructFieldSchema(original),
                SchemaUtils.convertToGrpcStructFieldSchema(actual));
    }

    @Test
    void createsStructArrayFromGenericVectorArray() {
        MilvusClientV2 client = Mockito.mock(MilvusClientV2.class);
        CatalogTable table = buildCatalogTable(Collections.singletonList(
                PhysicalColumn.builder().name("colbert")
                        .dataType(ArrayType.of(ArrayType.FLOAT_ARRAY_TYPE)).scale(2).build()),
                new HashMap<>());
        new CatalogUtils(client, ReadonlyConfig.fromMap(new HashMap<>()))
                .createTableInternal(TablePath.of("default", "target"), table);
        ArgumentCaptor<CreateCollectionReq> captor = ArgumentCaptor.forClass(CreateCollectionReq.class);
        Mockito.verify(client).createCollection(captor.capture());
        CreateCollectionReq.CollectionSchema schema = captor.getValue().getCollectionSchema();
        Assertions.assertEquals(1, schema.getStructFields().size());
        Assertions.assertFalse(schema.getFieldSchemaList().stream()
                .anyMatch(field -> "colbert".equals(field.getName())));
        CreateCollectionReq.StructFieldSchema struct = schema.getStructFields().get(0);
        Assertions.assertEquals("colbert", struct.getName());
        Assertions.assertEquals(4096, struct.getMaxCapacity());
        Assertions.assertEquals("vector", struct.getFields().get(0).getName());
        Assertions.assertEquals(2, struct.getFields().get(0).getDimension());
        Assertions.assertEquals(io.milvus.grpc.DataType.ArrayOfVector,
                SchemaUtils.convertToGrpcStructFieldSchema(struct)
                        .getFields(0).getDataType());
        Assertions.assertTrue(table.getTableSchema().getColumns().get(0).getOptions() == null
                || table.getTableSchema().getColumns().get(0).getOptions().isEmpty());
        Mockito.verify(client, Mockito.never()).createIndex(Mockito.any());
    }

    @ParameterizedTest
    @CsvSource({"false,all", "false,clips", "false,colbert", "false,both",
            "true,all", "true,clips", "true,colbert", "true,both"})
    void preservesExistingStructsAlongsideVectorArrays(boolean explicitSchema, String selection) {
        MilvusClientV2 client = Mockito.mock(MilvusClientV2.class);
        CreateCollectionReq.StructFieldSchema clips = CreateCollectionReq.StructFieldSchema.builder()
                .name("clips").maxCapacity(16).fields(Arrays.asList(
                        CreateCollectionReq.FieldSchema.builder().name("embedding")
                                .dataType(DataType.FloatVector).dimension(8).build(),
                        CreateCollectionReq.FieldSchema.builder().name("label")
                                .dataType(DataType.VarChar).maxLength(64).build())).build();
        CatalogTable table = buildCatalogTable(Arrays.asList(
                MilvusSourceConverter.convertStructFieldToColumn(clips),
                PhysicalColumn.builder().name("colbert")
                        .dataType(ArrayType.of(ArrayType.FLOAT_ARRAY_TYPE)).scale(2).build()), new HashMap<>());
        Map<String, Object> config = new HashMap<>();
        if (explicitSchema) {
            Map<String, Object> id = new HashMap<>();
            id.put("field_name", "id");
            id.put("data_type", DataType.Int64.getCode());
            id.put("is_primary_key", true);
            config.put("field_schema", Collections.singletonList(id));
        }
        if (!"all".equals(selection)) {
            config.put("struct_fields", "both".equals(selection)
                    ? Arrays.asList("clips", "colbert") : Collections.singletonList(selection));
        }
        new CatalogUtils(client, ReadonlyConfig.fromMap(config))
                .createTableInternal(TablePath.of("default", "target"), table);
        ArgumentCaptor<CreateCollectionReq> captor = ArgumentCaptor.forClass(CreateCollectionReq.class);
        Mockito.verify(client).createCollection(captor.capture());
        List<CreateCollectionReq.StructFieldSchema> structs = captor.getValue().getCollectionSchema().getStructFields();
        Set<String> expected = "all".equals(selection)
                ? (explicitSchema ? setOf("clips") : setOf("clips", "colbert"))
                : ("both".equals(selection) ? setOf("clips", "colbert") : setOf(selection));
        Assertions.assertEquals(expected, structs.stream().map(CreateCollectionReq.StructFieldSchema::getName)
                .collect(java.util.stream.Collectors.toSet()));
        if (expected.contains("clips")) {
            CreateCollectionReq.StructFieldSchema actual = structs.stream()
                    .filter(field -> "clips".equals(field.getName())).findFirst().get();
            Assertions.assertEquals(clips.getMaxCapacity(), actual.getMaxCapacity());
            Assertions.assertEquals(gson.toJsonTree(clips.getFields()), gson.toJsonTree(actual.getFields()));
        }
    }

    @Test
    void fieldSchemaDoesNotIncludeUnselectedVectorArrays() {
        MilvusClientV2 client = Mockito.mock(MilvusClientV2.class);
        CatalogTable table = buildCatalogTable(Arrays.asList(
                buildColumn("id", BasicType.LONG_TYPE, null),
                buildColumn("dense", VectorType.VECTOR_FLOAT_TYPE, null),
                PhysicalColumn.builder().name("colbert")
                        .dataType(ArrayType.of(ArrayType.FLOAT_ARRAY_TYPE)).scale(2).build()), new HashMap<>());
        Map<String, Object> id = new HashMap<>();
        id.put("field_name", "id");
        id.put("data_type", DataType.Int64.getCode());
        id.put("is_primary_key", true);
        Map<String, Object> dense = new HashMap<>();
        dense.put("field_name", "dense");
        dense.put("data_type", DataType.FloatVector.getCode());
        dense.put("dimension", 2);
        new CatalogUtils(client, ReadonlyConfig.fromMap(
                Collections.singletonMap("field_schema", Arrays.asList(id, dense))))
                .createTableInternal(TablePath.of("default", "target"), table);
        ArgumentCaptor<CreateCollectionReq> captor = ArgumentCaptor.forClass(CreateCollectionReq.class);
        Mockito.verify(client).createCollection(captor.capture());
        CreateCollectionReq.CollectionSchema schema = captor.getValue().getCollectionSchema();
        Assertions.assertTrue(schema.getStructFields().isEmpty());
        Assertions.assertEquals(setOf("id", "dense"), schema.getFieldSchemaList().stream()
                .map(CreateCollectionReq.FieldSchema::getName).collect(java.util.stream.Collectors.toSet()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"colbert", "tokens"})
    void selectsVectorArrayThroughStructFieldsAlongsideFieldSchema(String targetName) {
        MilvusClientV2 client = Mockito.mock(MilvusClientV2.class);
        PhysicalColumn vector = PhysicalColumn.builder().name("colbert")
                .dataType(ArrayType.of(ArrayType.FLOAT_ARRAY_TYPE)).scale(2).build();
        CatalogTable table = buildCatalogTable(Arrays.asList(
                buildColumn("id", BasicType.LONG_TYPE, null),
                (PhysicalColumn) vector.rename(targetName),
                PhysicalColumn.builder().name("unselected")
                        .dataType(ArrayType.of(ArrayType.FLOAT_ARRAY_TYPE)).scale(4).build()), new HashMap<>());
        Map<String, Object> id = new HashMap<>();
        id.put("field_name", "id");
        id.put("data_type", DataType.Int64.getCode());
        id.put("is_primary_key", true);
        Map<String, Object> config = new HashMap<>();
        config.put("field_schema", Collections.singletonList(id));
        config.put("struct_fields", Collections.singletonList(targetName));
        new CatalogUtils(client, ReadonlyConfig.fromMap(config))
                .createTableInternal(TablePath.of("default", "target"), table);
        ArgumentCaptor<CreateCollectionReq> captor = ArgumentCaptor.forClass(CreateCollectionReq.class);
        Mockito.verify(client).createCollection(captor.capture());
        CreateCollectionReq.CollectionSchema schema = captor.getValue().getCollectionSchema();
        Assertions.assertEquals(1, schema.getFieldSchemaList().size());
        Assertions.assertEquals("id", schema.getFieldSchemaList().get(0).getName());
        Assertions.assertEquals(1, schema.getStructFields().size());
        CreateCollectionReq.StructFieldSchema struct = schema.getStructFields().get(0);
        Assertions.assertEquals(targetName, struct.getName());
        Assertions.assertEquals(4096, struct.getMaxCapacity());
        Assertions.assertEquals("vector", struct.getFields().get(0).getName());
        Assertions.assertEquals(2, struct.getFields().get(0).getDimension());
    }

    @ParameterizedTest
    @ValueSource(strings = {"colbert", "tokens"})
    void doesNotDuplicateExplicitNonStructFieldDefinition(String targetName) {
        MilvusClientV2 client = Mockito.mock(MilvusClientV2.class);
        CatalogTable table = buildCatalogTable(Collections.singletonList(
                PhysicalColumn.builder().name("colbert")
                        .dataType(ArrayType.of(ArrayType.FLOAT_ARRAY_TYPE)).scale(2).build()), new HashMap<>());
        Map<String, Object> field = new HashMap<>();
        field.put("source_field_name", "colbert");
        field.put("field_name", targetName);
        field.put("data_type", DataType.JSON.getCode());
        new CatalogUtils(client, ReadonlyConfig.fromMap(
                Collections.singletonMap("field_schema", Collections.singletonList(field))))
                .createTableInternal(TablePath.of("default", "target"), table);
        ArgumentCaptor<CreateCollectionReq> captor = ArgumentCaptor.forClass(CreateCollectionReq.class);
        Mockito.verify(client).createCollection(captor.capture());
        CreateCollectionReq.CollectionSchema schema = captor.getValue().getCollectionSchema();
        Assertions.assertTrue(schema.getStructFields().isEmpty());
        Assertions.assertEquals(1, schema.getFieldSchemaList().size());
        Assertions.assertEquals(targetName, schema.getFieldSchemaList().get(0).getName());
        Assertions.assertEquals(DataType.JSON, schema.getFieldSchemaList().get(0).getDataType());
    }

    // ========================
    // collectSourceFieldNames
    // ========================

    @Test
    void testCollectSourceFieldNames_regularColumns() {
        CatalogTable table = buildCatalogTable(
                Arrays.asList(
                        buildColumn("id", BasicType.LONG_TYPE, null),
                        buildColumn("name", BasicType.STRING_TYPE, null),
                        buildColumn("vec", VectorType.VECTOR_FLOAT_TYPE, null)
                ),
                new HashMap<>()
        );

        Set<String> result = catalogUtils.collectSourceFieldNames(table);
        Assertions.assertEquals(setOf("id", "name", "vec"), result);
    }

    @Test
    void testCollectSourceFieldNames_skipsMetadataColumns() {
        Map<String, Object> metaOptions = new HashMap<>();
        metaOptions.put(CommonOptions.METADATA.getName(), true);

        CatalogTable table = buildCatalogTable(
                Arrays.asList(
                        buildColumn("id", BasicType.LONG_TYPE, null),
                        buildColumn("$meta", BasicType.STRING_TYPE, metaOptions)
                ),
                new HashMap<>()
        );

        Set<String> result = catalogUtils.collectSourceFieldNames(table);
        Assertions.assertEquals(setOf("id"), result);
    }

    @Test
    void testCollectSourceFieldNames_metadataFalseNotSkipped() {
        Map<String, Object> metaOptions = new HashMap<>();
        metaOptions.put(CommonOptions.METADATA.getName(), false);

        CatalogTable table = buildCatalogTable(
                Arrays.asList(
                        buildColumn("id", BasicType.LONG_TYPE, null),
                        buildColumn("dynamic", BasicType.STRING_TYPE, metaOptions)
                ),
                new HashMap<>()
        );

        Set<String> result = catalogUtils.collectSourceFieldNames(table);
        Assertions.assertEquals(setOf("id", "dynamic"), result);
    }

    @Test
    void testCollectSourceFieldNames_nullOptions() {
        CatalogTable table = buildCatalogTable(
                Arrays.asList(buildColumn("id", BasicType.LONG_TYPE, null)),
                new HashMap<>()
        );

        Set<String> result = catalogUtils.collectSourceFieldNames(table);
        Assertions.assertEquals(setOf("id"), result);
    }

    // ========================
    // collectTargetFieldNames
    // ========================

    @Test
    void testCollectTargetFieldNames_noFieldSchemaConfig_fallsBackToSource() {
        // catalogUtils has empty fieldSchemaMap (default setUp)
        CatalogTable table = buildCatalogTable(
                Arrays.asList(
                        buildColumn("id", BasicType.LONG_TYPE, null),
                        buildColumn("vec", VectorType.VECTOR_FLOAT_TYPE, null)
                ),
                new HashMap<>()
        );

        Set<String> result = catalogUtils.collectTargetFieldNames(table);
        Assertions.assertEquals(setOf("id", "vec"), result);
    }

    @Test
    void testCollectTargetFieldNames_withFieldSchemaConfig() {
        // Create CatalogUtils with field_schema config
        // MilvusFieldSchema uses @SerializedName("field_name") for fieldName
        Map<String, Object> fieldSchema = new HashMap<>();
        fieldSchema.put("field_name", "target_id");
        fieldSchema.put("data_type", 5); // Int64

        Map<String, Object> configMap = new HashMap<>();
        configMap.put("field_schema", Arrays.asList(fieldSchema));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogUtils utilsWithSchema = new CatalogUtils(null, config);

        CatalogTable table = buildCatalogTable(
                Arrays.asList(buildColumn("id", BasicType.LONG_TYPE, null)),
                new HashMap<>()
        );

        Set<String> result = utilsWithSchema.collectTargetFieldNames(table);
        Assertions.assertTrue(result.contains("target_id"));
        Assertions.assertFalse(result.contains("id"));
    }

    @Test
    void testCreateFieldSchemaFromConfig_preservesDescription() {
        MilvusFieldSchema fieldConfig = MilvusFieldSchema.builder()
                .fieldName("content")
                .dataType(DataType.Text.getCode())
                .description("TEXT field with analyzer")
                .build();

        CreateCollectionReq.FieldSchema result =
                catalogUtils.createFieldSchemaFromConfig(fieldConfig);

        Assertions.assertEquals("TEXT field with analyzer", result.getDescription());
    }

    // ========================
    // buildIndexParam
    // ========================

    @ParameterizedTest
    @CsvSource({"false,false,false", "false,false,true", "false,true,false", "false,true,true",
            "true,false,false", "true,false,true", "true,true,false", "true,true,true"})
    void preservesIndexesOnlyForSelectedStructChildren(boolean explicitSchema, boolean selected, boolean dynamic) {
        CreateCollectionReq.StructFieldSchema struct = CreateCollectionReq.StructFieldSchema.builder()
                .name("objects").maxCapacity(16).fields(Arrays.asList(
                        CreateCollectionReq.FieldSchema.builder().name("embedding")
                                .dataType(DataType.FloatVector).dimension(4).build(),
                        CreateCollectionReq.FieldSchema.builder().name("bounding_box")
                                .dataType(DataType.Array).elementType(DataType.Float).maxCapacity(4).build())).build();
        Map<String, String> index = new HashMap<>();
        index.put("fieldName", "objects[embedding]");
        index.put("indexName", "idx_struct_embedding");
        index.put("indexType", "HNSW");
        index.put("metricType", "IP");
        Map<String, String> options = new HashMap<>();
        options.put(MilvusConstants.INDEX_LIST, gson.toJson(Collections.singletonList(index)));
        CatalogTable table = buildCatalogTable(Arrays.asList(
                buildColumn("id", BasicType.LONG_TYPE, null), MilvusSourceConverter.convertStructFieldToColumn(struct)), options);
        Map<String, Object> config = new HashMap<>();
        config.put("struct_fields", Collections.singletonList(selected ? "objects" : "other"));
        config.put("enable_dynamic_field", dynamic);
        if (explicitSchema) {
            Map<String, Object> id = new HashMap<>();
            id.put("field_name", "id");
            id.put("data_type", DataType.Int64.getCode());
            config.put("field_schema", Collections.singletonList(id));
        }
        CatalogUtils utils = new CatalogUtils(null, ReadonlyConfig.fromMap(config));
        List<IndexParam> actual = utils.parseIndexParamsFromSource(table);
        Assertions.assertEquals(selected ? 1 : 0, actual.size());
        if (selected) {
            Assertions.assertEquals("objects[embedding]", actual.get(0).getFieldName());
            Assertions.assertEquals("idx_struct_embedding", actual.get(0).getIndexName());
            Assertions.assertEquals(IndexParam.IndexType.HNSW, actual.get(0).getIndexType());
            Assertions.assertEquals(IndexParam.MetricType.IP, actual.get(0).getMetricType());
        }
    }

    @Test
    void testBuildIndexParam_fieldInTarget_returnsIndex() {
        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "vec");
        indexInfo.put("indexName", "vec_idx");
        indexInfo.put("indexType", "HNSW");
        indexInfo.put("metricType", "COSINE");

        Set<String> targetFields = setOf("id", "vec");
        Set<String> sourceFields = setOf("id", "vec");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, sourceFields, false, gson, extraParamsType);

        Assertions.assertNotNull(result);
        Assertions.assertEquals("vec", result.getFieldName());
        Assertions.assertEquals("vec_idx", result.getIndexName());
        Assertions.assertEquals(IndexParam.IndexType.HNSW, result.getIndexType());
        Assertions.assertEquals(IndexParam.MetricType.COSINE, result.getMetricType());
    }

    @Test
    void testBuildIndexParam_fieldNotInTarget_sourceField_skipped() {
        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "old_vec");
        indexInfo.put("indexName", "old_vec_idx");
        indexInfo.put("indexType", "HNSW");
        indexInfo.put("metricType", "L2");

        Set<String> targetFields = setOf("id", "new_vec");
        Set<String> sourceFields = setOf("id", "old_vec", "new_vec");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, sourceFields, false, gson, extraParamsType);

        Assertions.assertNull(result, "Should skip index on source-only field not synced to target");
    }

    @Test
    void testBuildIndexParam_dynamicFieldIndex_enableDynamic_allowed() {
        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "dynamic_field");
        indexInfo.put("indexName", "dyn_idx");
        indexInfo.put("indexType", "INVERTED");

        Set<String> targetFields = setOf("id", "vec");
        Set<String> sourceFields = setOf("id", "vec");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, sourceFields, true, gson, extraParamsType);

        Assertions.assertNotNull(result, "Dynamic field index should be allowed when enableDynamicField=true");
        Assertions.assertEquals("dynamic_field", result.getFieldName());
    }

    @Test
    void testBuildIndexParam_dynamicFieldIndex_disableDynamic_skipped() {
        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "dynamic_field");
        indexInfo.put("indexName", "dyn_idx");
        indexInfo.put("indexType", "INVERTED");

        Set<String> targetFields = setOf("id", "vec");
        Set<String> sourceFields = setOf("id", "vec");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, sourceFields, false, gson, extraParamsType);

        Assertions.assertNull(result, "Dynamic field index should be skipped when enableDynamicField=false");
    }

    @Test
    void testBuildIndexParam_nullFieldName_throwsException() {
        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", null);
        indexInfo.put("indexName", "idx");
        indexInfo.put("indexType", "HNSW");

        Assertions.assertThrows(MilvusConnectorException.class, () ->
                catalogUtils.buildIndexParam(indexInfo, setOf("id"), setOf("id"), false, gson, extraParamsType));
    }

    @Test
    void testBuildIndexParam_emptyTargetFieldNames_skipsFiltering() {
        // When targetFieldNames is empty, all indexes should pass through
        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "any_field");
        indexInfo.put("indexName", "any_idx");
        indexInfo.put("indexType", "HNSW");
        indexInfo.put("metricType", "L2");

        Set<String> emptyTarget = Collections.emptySet();
        Set<String> emptySource = Collections.emptySet();

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, emptyTarget, emptySource, false, gson, extraParamsType);

        Assertions.assertNotNull(result, "Should allow all indexes when targetFieldNames is empty");
    }

    @Test
    void testBuildIndexParam_trieIndexTypeName_preservesTrie() {
        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "varchar_field");
        indexInfo.put("indexName", "trie_idx");
        indexInfo.put("indexType", "Trie");

        Set<String> targetFields = setOf("varchar_field");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, targetFields, false, gson, extraParamsType);

        Assertions.assertNotNull(result);
        Assertions.assertEquals(IndexParam.IndexType.TRIE, result.getIndexType());
    }

    @Test
    void testBuildIndexParam_noneIndexType_usesSdkDefaultAndPreservesMetric() {
        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "vec");
        indexInfo.put("indexName", "idx");
        indexInfo.put("indexType", "None");
        indexInfo.put("metricType", "COSINE");

        Set<String> targetFields = setOf("vec");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, targetFields, false, gson, extraParamsType);

        Assertions.assertNotNull(result);
        Assertions.assertEquals(IndexParam.IndexType.AUTOINDEX, result.getIndexType());
        Assertions.assertEquals(IndexParam.MetricType.COSINE, result.getMetricType());
    }

    @Test
    void testBuildIndexParam_blankIndexType_usesSdkDefault() {
        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "vec");
        indexInfo.put("indexName", "idx");
        indexInfo.put("indexType", "");
        indexInfo.put("metricType", "L2");

        Set<String> targetFields = setOf("vec");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, targetFields, false, gson, extraParamsType);

        Assertions.assertNotNull(result);
        Assertions.assertEquals(IndexParam.IndexType.AUTOINDEX, result.getIndexType());
    }

    @Test
    void testBuildIndexParam_missingIndexType_usesSdkDefault() {
        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "vec");
        indexInfo.put("indexName", "idx");
        indexInfo.put("metricType", "L2");

        Set<String> targetFields = setOf("vec");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, targetFields, false, gson, extraParamsType);

        Assertions.assertNotNull(result);
        Assertions.assertEquals(IndexParam.IndexType.AUTOINDEX, result.getIndexType());
    }

    @Test
    void testBuildIndexParam_unknownIndexType_failsLoudly() {
        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "vec");
        indexInfo.put("indexName", "idx");
        indexInfo.put("indexType", "NONEXISTENT_TYPE");
        indexInfo.put("metricType", "L2");

        Set<String> targetFields = setOf("vec");

        MilvusConnectorException exception = Assertions.assertThrows(
                MilvusConnectorException.class,
                () -> catalogUtils.buildIndexParam(
                        indexInfo, targetFields, targetFields, false, gson, extraParamsType));

        Assertions.assertTrue(exception.getMessage().contains(
                "Unsupported Milvus index type from source: NONEXISTENT_TYPE. Please upgrade VTS/Milvus Java SDK or recreate the source index with a supported type."));
    }

    @Test
    void testBuildIndexParam_noMetricType_setsNull() {
        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "scalar_field");
        indexInfo.put("indexName", "scalar_idx");
        indexInfo.put("indexType", "INVERTED");

        Set<String> targetFields = setOf("scalar_field");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, targetFields, false, gson, extraParamsType);

        Assertions.assertNotNull(result);
        Assertions.assertNull(result.getMetricType());
    }

    @Test
    void testBuildIndexParam_withExtraParams() {
        Map<String, Object> extraParams = new HashMap<>();
        extraParams.put("nlist", 1024);
        extraParams.put("M", 16);

        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "vec");
        indexInfo.put("indexName", "vec_idx");
        indexInfo.put("indexType", "HNSW");
        indexInfo.put("metricType", "L2");
        indexInfo.put("extraParams", gson.toJson(extraParams));

        Set<String> targetFields = setOf("vec");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, targetFields, false, gson, extraParamsType);

        Assertions.assertNotNull(result);
        Assertions.assertNotNull(result.getExtraParams());
        Assertions.assertEquals(16L, ((Number) result.getExtraParams().get("M")).longValue());
    }

    @Test
    void testBuildIndexParam_extraParamsIndexType_isNotForwardedTwice() {
        // Milvus describeIndex exposes index_type/metric_type again inside the index
        // params; forwarding them as extraParams makes the SDK send the key twice and
        // the server rejects the whole create index request (1100 duplicated index param).
        Map<String, Object> extraParams = new HashMap<>();
        extraParams.put("index_type", "AUTOINDEX");
        extraParams.put("metric_type", "COSINE");

        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "vec");
        indexInfo.put("indexName", "vec_idx");
        indexInfo.put("indexType", "AUTOINDEX");
        indexInfo.put("metricType", "COSINE");
        indexInfo.put("extraParams", gson.toJson(extraParams));

        Set<String> targetFields = setOf("vec");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, targetFields, false, gson, extraParamsType);

        Assertions.assertEquals(IndexParam.IndexType.AUTOINDEX, result.getIndexType());
        Assertions.assertEquals(IndexParam.MetricType.COSINE, result.getMetricType());
        Assertions.assertTrue(result.getExtraParams() == null || result.getExtraParams().isEmpty());
    }

    @Test
    void testBuildIndexParam_indexTypeOnlyInExtraParams_isPromoted() {
        Map<String, Object> extraParams = new HashMap<>();
        extraParams.put("index_type", "HNSW");
        extraParams.put("M", 16);

        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "vec");
        indexInfo.put("indexName", "vec_idx");
        indexInfo.put("extraParams", gson.toJson(extraParams));

        Set<String> targetFields = setOf("vec");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, targetFields, false, gson, extraParamsType);

        // The type is kept, but expressed through the dedicated field only
        Assertions.assertEquals(IndexParam.IndexType.HNSW, result.getIndexType());
        Assertions.assertEquals(16L, ((Number) result.getExtraParams().get("M")).longValue());
        Assertions.assertFalse(result.getExtraParams().containsKey("index_type"));
    }

    @Test
    void testBuildIndexParam_metricTypeOnlyInExtraParams_isPromoted() {
        Map<String, Object> extraParams = new HashMap<>();
        extraParams.put("metric_type", "IP");

        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "vec");
        indexInfo.put("indexName", "vec_idx");
        indexInfo.put("indexType", "AUTOINDEX");
        indexInfo.put("extraParams", gson.toJson(extraParams));

        Set<String> targetFields = setOf("vec");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, targetFields, false, gson, extraParamsType);

        Assertions.assertEquals(IndexParam.MetricType.IP, result.getMetricType());
        Assertions.assertTrue(result.getExtraParams() == null || result.getExtraParams().isEmpty());
    }

    @Test
    void testBuildIndexParam_emptyExtraParams_noExtraParamsSet() {
        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "vec");
        indexInfo.put("indexName", "vec_idx");
        indexInfo.put("indexType", "HNSW");
        indexInfo.put("extraParams", "");

        Set<String> targetFields = setOf("vec");

        IndexParam result = catalogUtils.buildIndexParam(
                indexInfo, targetFields, targetFields, false, gson, extraParamsType);

        Assertions.assertNotNull(result);
    }

    // ========================
    // parseIndexParamsFromSource (integration)
    // ========================

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"[]", "null"})
    void testCreateIndex_skipsMissingOrEmptySourceIndexes(String indexList) {
        MilvusClientV2 client = Mockito.mock(MilvusClientV2.class);
        CatalogUtils utils = new CatalogUtils(client, ReadonlyConfig.fromMap(new HashMap<>()));
        Map<String, String> options = new HashMap<>();
        if (indexList != null) {
            options.put(MilvusConstants.INDEX_LIST, indexList);
        }
        CatalogTable table = buildCatalogTable(
                Arrays.asList(buildColumn("vec", VectorType.VECTOR_FLOAT_TYPE, null)), options);

        utils.createIndex(TablePath.of("default", "target"), table);

        Mockito.verifyNoInteractions(client);
    }

    @Test
    void testCreateIndex_skipsIndexesFilteredByTargetSchema() {
        MilvusClientV2 client = Mockito.mock(MilvusClientV2.class);
        CatalogUtils utils = new CatalogUtils(client, ReadonlyConfig.fromMap(new HashMap<>()));
        Map<String, String> options = new HashMap<>();
        options.put(MilvusConstants.INDEX_LIST,
                "[{\"fieldName\":\"removed_field\",\"indexType\":\"INVERTED\"}]");
        options.put(MilvusConstants.ENABLE_DYNAMIC_FIELD, "false");
        CatalogTable table = buildCatalogTable(
                Arrays.asList(buildColumn("id", BasicType.LONG_TYPE, null)), options);

        utils.createIndex(TablePath.of("default", "target"), table);

        Mockito.verifyNoInteractions(client);
    }

    @Test
    void testCreateIndex_submitsApplicableSourceIndexes() {
        MilvusClientV2 client = Mockito.mock(MilvusClientV2.class);
        CatalogUtils utils = new CatalogUtils(client, ReadonlyConfig.fromMap(new HashMap<>()));
        Map<String, String> options = new HashMap<>();
        options.put(MilvusConstants.INDEX_LIST,
                "[{\"fieldName\":\"vec\",\"indexName\":\"vec_idx\",\"indexType\":\"HNSW\",\"metricType\":\"L2\"}]");
        CatalogTable table = buildCatalogTable(
                Arrays.asList(buildColumn("vec", VectorType.VECTOR_FLOAT_TYPE, null)), options);

        utils.createIndex(TablePath.of("default", "target"), table);

        ArgumentCaptor<CreateIndexReq> captor = ArgumentCaptor.forClass(CreateIndexReq.class);
        Mockito.verify(client).createIndex(captor.capture());
        CreateIndexReq request = captor.getValue();
        Assertions.assertEquals("target", request.getCollectionName());
        Assertions.assertEquals(1, request.getIndexParams().size());
        IndexParam index = request.getIndexParams().get(0);
        Assertions.assertEquals("vec", index.getFieldName());
        Assertions.assertEquals("vec_idx", index.getIndexName());
        Assertions.assertEquals(IndexParam.IndexType.HNSW, index.getIndexType());
        Assertions.assertEquals(IndexParam.MetricType.L2, index.getMetricType());
    }

    @Test
    void testCreateIndex_sourceIndexWithNestedIndexParams_sendsNoDuplicateKeys() {
        MilvusClientV2 client = Mockito.mock(MilvusClientV2.class);
        CatalogUtils utils = new CatalogUtils(client, ReadonlyConfig.fromMap(new HashMap<>()));

        Map<String, Object> sourceIndexParams = new HashMap<>();
        sourceIndexParams.put("index_type", "AUTOINDEX");
        sourceIndexParams.put("metric_type", "COSINE");
        sourceIndexParams.put("nlist", 1024);

        Map<String, String> indexInfo = new HashMap<>();
        indexInfo.put("fieldName", "vec");
        indexInfo.put("indexName", "vec_idx");
        indexInfo.put("indexType", "AUTOINDEX");
        indexInfo.put("metricType", "COSINE");
        indexInfo.put("extraParams", gson.toJson(sourceIndexParams));

        Map<String, String> options = new HashMap<>();
        options.put(MilvusConstants.INDEX_LIST, gson.toJson(Collections.singletonList(indexInfo)));
        CatalogTable table = buildCatalogTable(
                Arrays.asList(buildColumn("vec", VectorType.VECTOR_FLOAT_TYPE, null)), options);

        utils.createIndex(TablePath.of("default", "target"), table);

        ArgumentCaptor<CreateIndexReq> captor = ArgumentCaptor.forClass(CreateIndexReq.class);
        Mockito.verify(client).createIndex(captor.capture());
        IndexParam index = captor.getValue().getIndexParams().get(0);
        Assertions.assertEquals(IndexParam.IndexType.AUTOINDEX, index.getIndexType());
        Assertions.assertEquals(IndexParam.MetricType.COSINE, index.getMetricType());
        Map<String, Object> extraParams = index.getExtraParams();
        Assertions.assertNotNull(extraParams);
        Assertions.assertFalse(extraParams.containsKey("index_type"));
        Assertions.assertFalse(extraParams.containsKey("metric_type"));
        Assertions.assertEquals(1024L, ((Number) extraParams.get("nlist")).longValue());
    }

    @Test
    void testParseIndexParamsFromSource_noIndexList() {
        CatalogTable table = buildCatalogTable(
                Arrays.asList(buildColumn("id", BasicType.LONG_TYPE, null)),
                new HashMap<>()
        );

        List<IndexParam> result = catalogUtils.parseIndexParamsFromSource(table);
        Assertions.assertTrue(result.isEmpty());
    }

    @Test
    void testParseIndexParamsFromSource_emptyIndexList() {
        Map<String, String> options = new HashMap<>();
        options.put(MilvusConstants.INDEX_LIST, "[]");

        CatalogTable table = buildCatalogTable(
                Arrays.asList(buildColumn("id", BasicType.LONG_TYPE, null)),
                options
        );

        List<IndexParam> result = catalogUtils.parseIndexParamsFromSource(table);
        Assertions.assertTrue(result.isEmpty());
    }

    @Test
    void testParseIndexParamsFromSource_filtersNonTargetFields() {
        List<Map<String, String>> indexes = new ArrayList<>();

        Map<String, String> idx1 = new HashMap<>();
        idx1.put("fieldName", "vec");
        idx1.put("indexName", "vec_idx");
        idx1.put("indexType", "HNSW");
        idx1.put("metricType", "L2");
        indexes.add(idx1);

        Map<String, String> idx2 = new HashMap<>();
        idx2.put("fieldName", "old_field");
        idx2.put("indexName", "old_idx");
        idx2.put("indexType", "INVERTED");
        indexes.add(idx2);

        Map<String, String> options = new HashMap<>();
        options.put(MilvusConstants.INDEX_LIST, gson.toJson(indexes));
        options.put(MilvusConstants.ENABLE_DYNAMIC_FIELD, "false");

        // Source has both fields, but we set up field_schema config for target with only "vec"
        Map<String, Object> fieldSchema = new HashMap<>();
        fieldSchema.put("field_name", "vec");
        fieldSchema.put("data_type", 101); // FloatVector
        fieldSchema.put("dimension", 128);

        Map<String, Object> configMap = new HashMap<>();
        configMap.put("field_schema", Arrays.asList(fieldSchema));
        ReadonlyConfig config = ReadonlyConfig.fromMap(configMap);
        CatalogUtils utilsWithSchema = new CatalogUtils(null, config);

        CatalogTable table = buildCatalogTable(
                Arrays.asList(
                        buildColumn("vec", VectorType.VECTOR_FLOAT_TYPE, null),
                        buildColumn("old_field", BasicType.STRING_TYPE, null)
                ),
                options
        );

        List<IndexParam> result = utilsWithSchema.parseIndexParamsFromSource(table);
        Assertions.assertEquals(1, result.size());
        Assertions.assertEquals("vec", result.get(0).getFieldName());
    }

    @Test
    void testParseIndexParamsFromSource_allowsDynamicFieldIndex() {
        List<Map<String, String>> indexes = new ArrayList<>();

        Map<String, String> idx1 = new HashMap<>();
        idx1.put("fieldName", "dyn_key");
        idx1.put("indexName", "dyn_idx");
        idx1.put("indexType", "INVERTED");
        indexes.add(idx1);

        Map<String, String> options = new HashMap<>();
        options.put(MilvusConstants.INDEX_LIST, gson.toJson(indexes));
        options.put(MilvusConstants.ENABLE_DYNAMIC_FIELD, "true");

        CatalogTable table = buildCatalogTable(
                Arrays.asList(buildColumn("id", BasicType.LONG_TYPE, null)),
                options
        );

        List<IndexParam> result = catalogUtils.parseIndexParamsFromSource(table);
        // "dyn_key" is not in source fields (only "id" is), and dynamic is enabled
        // Since target==source (no field_schema), target is {"id"}, so dyn_key is not in target
        // dyn_key is not in sourceFields either, so it's treated as dynamic field
        Assertions.assertEquals(1, result.size());
        Assertions.assertEquals("dyn_key", result.get(0).getFieldName());
    }

    @Test
    void testParseIndexParamsFromSource_trieIndexTypeNamePreserved() {
        List<Map<String, String>> indexes = new ArrayList<>();

        Map<String, String> idx = new HashMap<>();
        idx.put("fieldName", "name");
        idx.put("indexName", "name_trie");
        idx.put("indexType", "Trie");
        indexes.add(idx);

        Map<String, String> options = new HashMap<>();
        options.put(MilvusConstants.INDEX_LIST, gson.toJson(indexes));

        CatalogTable table = buildCatalogTable(
                Arrays.asList(buildColumn("name", BasicType.STRING_TYPE, null)),
                options
        );

        List<IndexParam> result = catalogUtils.parseIndexParamsFromSource(table);
        Assertions.assertEquals(1, result.size());
        Assertions.assertEquals(IndexParam.IndexType.TRIE, result.get(0).getIndexType());
    }

    @Test
    void testGetPartitionNum_usesSourceValue() {
        Map<String, String> options = new HashMap<>();
        options.put(MilvusConstants.PARTITION_NUM, "100");

        Assertions.assertEquals(100, catalogUtils.getPartitionNum(options));
    }

    @Test
    void testGetPartitionNum_configOverridesSourceValue() {
        Map<String, String> options = new HashMap<>();
        options.put(MilvusConstants.PARTITION_NUM, "100");

        Map<String, Object> configMap = new HashMap<>();
        configMap.put("partition_num", 128);
        CatalogUtils utilsWithConfig = new CatalogUtils(null, ReadonlyConfig.fromMap(configMap));

        Assertions.assertEquals(128, utilsWithConfig.getPartitionNum(options));
    }

    @Test
    void testGetPartitionNum_invalidSourceValueIgnored() {
        Map<String, String> options = new HashMap<>();
        options.put(MilvusConstants.PARTITION_NUM, "invalid");

        Assertions.assertNull(catalogUtils.getPartitionNum(options));
    }

    @Test
    void testMilvusSourcePartitionKeyMetadataRestoredToSinkSchema() {
        CreateCollectionReq.FieldSchema sourceField = CreateCollectionReq.FieldSchema.builder()
                .name("tenant_id")
                .dataType(DataType.VarChar)
                .maxLength(128)
                .isPartitionKey(true)
                .build();

        PhysicalColumn sourceColumn = MilvusSourceConverter.convertColumn(sourceField);
        Assertions.assertEquals(
                true,
                sourceColumn.getOptions().get(MilvusConstants.IS_PARTITION_KEY));

        CreateCollectionReq.FieldSchema targetField =
                MilvusSchemaConverter.convertToFieldType(sourceColumn, null);
        Assertions.assertTrue(targetField.getIsPartitionKey());
    }

    // ========================
    // Helpers
    // ========================

    private PhysicalColumn buildColumn(String name, org.apache.seatunnel.api.table.type.SeaTunnelDataType<?> dataType,
                                        Map<String, Object> options) {
        return PhysicalColumn.of(name, dataType, 0L, true, null, null, null, options);
    }

    private CatalogTable buildCatalogTable(List<PhysicalColumn> columns, Map<String, String> options) {
        TableSchema.Builder schemaBuilder = TableSchema.builder();
        for (PhysicalColumn col : columns) {
            schemaBuilder.column(col);
        }
        return CatalogTable.of(
                TableIdentifier.of("test", TablePath.of("default", "test_collection")),
                schemaBuilder.build(),
                options,
                new ArrayList<>(),
                ""
        );
    }

    /** Java 8-compatible substitute for {@code Set.of(...)}; preserves insertion order is not required here. */
    @SafeVarargs
    private static <T> Set<T> setOf(T... items) {
        return new HashSet<>(Arrays.asList(items));
    }
}
