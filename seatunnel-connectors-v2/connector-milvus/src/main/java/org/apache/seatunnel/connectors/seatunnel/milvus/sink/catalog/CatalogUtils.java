package org.apache.seatunnel.connectors.seatunnel.milvus.sink.catalog;

import com.google.gson.reflect.TypeToken;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.ToNumberPolicy;
import io.milvus.v2.client.MilvusClientV2;
import io.milvus.v2.common.ConsistencyLevel;
import io.milvus.v2.common.DataType;
import io.milvus.v2.common.IndexParam;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import io.milvus.v2.service.index.request.CreateIndexReq;
import io.milvus.v2.utils.SchemaUtils;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.apache.seatunnel.api.configuration.ReadonlyConfig;
import org.apache.seatunnel.api.table.catalog.CatalogTable;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.TablePath;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.CommonOptions;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.connectors.seatunnel.milvus.common.MilvusConstants;
import org.apache.seatunnel.connectors.seatunnel.milvus.exception.MilvusConnectionErrorCode;
import org.apache.seatunnel.connectors.seatunnel.milvus.exception.MilvusConnectorException;
import org.apache.seatunnel.connectors.seatunnel.milvus.sink.config.MilvusSinkConfig;
import static org.apache.seatunnel.connectors.seatunnel.milvus.sink.config.MilvusSinkConfig.ENABLE_DYNAMIC_FIELD;
import static org.apache.seatunnel.connectors.seatunnel.milvus.sink.config.MilvusSinkConfig.FIELD_SCHEMA;
import org.apache.seatunnel.connectors.seatunnel.milvus.sink.utils.MilvusSchemaConverter;

import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.stream.Collectors;

@Slf4j
public class CatalogUtils {
    private final MilvusClientV2 client;
    private final ReadonlyConfig config;
    private final Map<String, MilvusFieldSchema> fieldSchemaMap;

    CatalogUtils(MilvusClientV2 client, ReadonlyConfig config) {
        this.client = client;
        this.config = config;
        this.fieldSchemaMap = parseFieldSchemaConfig();
    }

    private Map<String, MilvusFieldSchema> parseFieldSchemaConfig() {
        Map<String, MilvusFieldSchema> schemaMap = new java.util.HashMap<>();

        if (config.get(FIELD_SCHEMA) != null && !config.get(FIELD_SCHEMA).isEmpty()) {
            Gson gson = new GsonBuilder().setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();
            for (Object field : config.get(FIELD_SCHEMA)) {
                Type type = new TypeToken<MilvusFieldSchema>() {
                }.getType();
                String json = gson.toJson(field);
                MilvusFieldSchema fieldSchema = gson.fromJson(json, type);
                if (fieldSchema == null || fieldSchema.getEffectiveFieldName() == null) {
                    throw new MilvusConnectorException(MilvusConnectionErrorCode.CREATE_COLLECTION_ERROR,
                            "Invalid field_schema entry, missing field name: " + field);
                }
                schemaMap.put(fieldSchema.getEffectiveFieldName(), fieldSchema);
            }
            log.info("Loaded field_schema config for {} fields", schemaMap.size());
        }

        return schemaMap;
    }

    void createIndex(TablePath tablePath, CatalogTable catalogTable) {
        List<IndexParam> indexParams = parseIndexParamsFromSource(catalogTable);
        if (indexParams.isEmpty()) {
            log.info("Skip creating indexes for table {}: no applicable source indexes", tablePath);
            return;
        }

        log.info("indexParams: {}", indexParams);
        CreateIndexReq createIndexReq = CreateIndexReq.builder()
                .collectionName(tablePath.getTableName())
                .indexParams(indexParams)
                .build();
        this.client.createIndex(createIndexReq);
    }

    List<IndexParam> parseIndexParamsFromSource(CatalogTable catalogTable) {
        List<IndexParam> indexParams = new ArrayList<>();
        Map<String, String> options = catalogTable.getOptions();

        String indexListStr = options.get(MilvusConstants.INDEX_LIST);
        if (StringUtils.isEmpty(indexListStr)
                || indexListStr.equals(MilvusConstants.EMPTY_JSON_ARRAY)) {
            return indexParams;
        }

        Gson gson = new GsonBuilder().setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();
        List<Map<String, String>> indexes;
        Type indexListType = new TypeToken<List<Map<String, String>>>() {}.getType();
        indexes = gson.fromJson(indexListStr, indexListType);

        if (indexes == null || indexes.isEmpty()) {
            return indexParams;
        }

        Set<String> targetFieldNames = collectTargetFieldNames(catalogTable);
        Set<String> sourceFieldNames = collectSourceFieldNames(catalogTable);
        boolean enableDynamicField = getEnableDynamicField(options);
        Type extraParamsType = new TypeToken<Map<String, Object>>() {}.getType();

        for (Map<String, String> indexInfo : indexes) {
            IndexParam indexParam = buildIndexParam(indexInfo, targetFieldNames, sourceFieldNames, enableDynamicField, gson, extraParamsType);
            if (indexParam != null) {
                indexParams.add(indexParam);
                log.info("Using existing index from source: {}", indexInfo);
            }
        }

        return indexParams;
    }

    /**
     * Collect all non-metadata column names from the source schema.
     * Used to distinguish explicit source fields from dynamic field keys.
     */
    Set<String> collectSourceFieldNames(CatalogTable catalogTable) {
        Set<String> sourceFieldNames = new HashSet<>();
        for (Column col : catalogTable.getTableSchema().getColumns()) {
            if (col.getOptions() != null
                    && col.getOptions().containsKey(CommonOptions.METADATA.getName())
                    && Boolean.TRUE.equals(col.getOptions().get(CommonOptions.METADATA.getName()))) {
                continue;
            }
            sourceFieldNames.add(col.getName());
        }
        return sourceFieldNames;
    }

    Set<String> collectTargetFieldNames(CatalogTable catalogTable) {
        Set<String> targetFields = fieldSchemaMap.isEmpty()
                ? collectSourceFieldNames(catalogTable) : new HashSet<>(fieldSchemaMap.keySet());
        for (CreateCollectionReq.StructFieldSchema struct : getStructFieldsFromColumnsAndConfig(catalogTable, new Gson())) {
            targetFields.add(struct.getName());
            for (CreateCollectionReq.FieldSchema field : struct.getFields()) {
                targetFields.add(struct.getName() + "[" + field.getName() + "]");
            }
        }
        return targetFields;
    }

    IndexParam buildIndexParam(Map<String, String> indexInfo, Set<String> targetFieldNames,
            Set<String> sourceFieldNames, boolean enableDynamicField, Gson gson, Type extraParamsType) {
        String fieldName = indexInfo.get(MilvusConstants.INDEX_FIELD_NAME);
        if (fieldName == null) {
            throw new MilvusConnectorException(MilvusConnectionErrorCode.CREATE_INDEX_ERROR,
                    "Index has null fieldName: " + indexInfo);
        }
        if (!targetFieldNames.isEmpty() && !targetFieldNames.contains(fieldName)) {
            Matcher structPath = SchemaUtils.STRUCT_SUB_FIELD_PATH.matcher(fieldName);
            boolean sourceStructField = structPath.matches() && sourceFieldNames.contains(structPath.group(1));
            if (sourceFieldNames.contains(fieldName) || sourceStructField) {
                // Field exists in source explicit schema but not synced to target — skip
                log.info("Skipping index '{}' on field '{}': source schema field not synced to target",
                        indexInfo.get(MilvusConstants.INDEX_NAME), fieldName);
                return null;
            } else if (enableDynamicField) {
                // Field not in any explicit schema — dynamic field index, data lives in $meta
                log.info("Index '{}' on field '{}' not in explicit schema, allowing as dynamic field index",
                        indexInfo.get(MilvusConstants.INDEX_NAME), fieldName);
            } else {
                log.info("Skipping index '{}' on field '{}': field not present in target schema",
                        indexInfo.get(MilvusConstants.INDEX_NAME), fieldName);
                return null;
            }
        }

        IndexParam.MetricType metricType = parseMetricType(indexInfo.get(MilvusConstants.METRIC_TYPE));
        IndexParam.IndexType indexType = parseIndexType(indexInfo.get(MilvusConstants.INDEX_TYPE));

        // The Milvus SDK always writes index_type (and metric_type when set) as dedicated
        // CreateIndexRequest params, so those keys must not survive inside extraParams:
        // sending them twice makes the server reject the request with
        // "duplicated index param (key=index_type)" (SERVER_ERROR 1100). Promote a value
        // that only exists in the source index params before dropping the duplicate so
        // the index type/metric is not silently lost.
        Map<String, Object> extraParams = parseExtraParams(indexInfo, gson, extraParamsType);
        if (extraParams != null) {
            String sourceIndexType = removeParam(extraParams, MilvusConstants.INDEX_TYPE_PARAM);
            if (indexType == null && sourceIndexType != null) {
                indexType = parseIndexType(sourceIndexType);
            }
            String sourceMetricType = removeParam(extraParams, MilvusConstants.METRIC_TYPE_PARAM);
            if (metricType == null && sourceMetricType != null) {
                metricType = parseMetricType(sourceMetricType);
            }
        }

        IndexParam.IndexParamBuilder builder = IndexParam.builder()
                .fieldName(fieldName)
                .metricType(metricType)
                .indexName(indexInfo.get(MilvusConstants.INDEX_NAME));
        if (indexType != null) {
            builder.indexType(indexType);
        }

        if (extraParams != null && !extraParams.isEmpty()) {
            builder.extraParams(extraParams);
            log.debug(
                    "Applied extraParams for index '{}': {}",
                    indexInfo.get(MilvusConstants.INDEX_NAME),
                    extraParams);
        }

        return builder.build();
    }

    private static Map<String, Object> parseExtraParams(
            Map<String, String> indexInfo, Gson gson, Type extraParamsType) {
        String rawExtraParams = indexInfo.get(MilvusConstants.EXTRA_PARAMS);
        if (StringUtils.isEmpty(rawExtraParams)) {
            return null;
        }
        return gson.fromJson(rawExtraParams, extraParamsType);
    }

    private static String removeParam(Map<String, Object> params, String key) {
        Object value = params.remove(key);
        return value == null ? null : String.valueOf(value);
    }

    IndexParam.MetricType parseMetricType(String metricType) {
        if (StringUtils.isBlank(metricType)) {
            return null;
        }
        return IndexParam.MetricType.valueOf(metricType);
    }

    IndexParam.IndexType parseIndexType(String indexType) {
        if (StringUtils.isBlank(indexType)
                || IndexParam.IndexType.None.getName().equalsIgnoreCase(indexType)) {
            return null;
        }
        for (IndexParam.IndexType value : IndexParam.IndexType.values()) {
            if (value.name().equals(indexType) || value.getName().equals(indexType)) {
                return value;
            }
        }
        throw new MilvusConnectorException(
                MilvusConnectionErrorCode.CREATE_INDEX_ERROR,
                String.format(
                        "Unsupported Milvus index type from source: %s. Please upgrade VTS/Milvus Java SDK or recreate the source index with a supported type.",
                        indexType));
    }

    void createTableInternal(TablePath tablePath, CatalogTable catalogTable) {
        // Delegate to specific method based on whether field_schema is configured
        if (!fieldSchemaMap.isEmpty()) {
            createTableFromFieldSchema(tablePath, catalogTable);
        } else {
            createTableFromSource(tablePath, catalogTable);
        }
    }

    /**
     * Create ordinary fields from field_schema config.
     * Struct fields are handled separately through struct_fields.
     */
    private void createTableFromFieldSchema(TablePath tablePath, CatalogTable catalogTable) {
        log.info("Creating collection from field_schema config, {} fields defined", fieldSchemaMap.size());

        List<CreateCollectionReq.FieldSchema> fieldSchemaList = new ArrayList<>();

        // Build all fields from config
        for (MilvusFieldSchema milvusFieldSchema : fieldSchemaMap.values()) {
            CreateCollectionReq.FieldSchema fieldSchema = createFieldSchemaFromConfig(milvusFieldSchema);
            fieldSchemaList.add(fieldSchema);
            log.info("Added field from config: {}", fieldSchema.getName());
        }

        // Extract struct fields from columns (if any) and merge with config
        List<CreateCollectionReq.StructFieldSchema> structFieldsList = getStructFieldsFromColumnsAndConfig(
                catalogTable, new GsonBuilder().setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create());

        // Create collection with configured schema
        createCollection(tablePath, catalogTable, fieldSchemaList, structFieldsList);
    }

    /**
     * Create collection schema from source schema.
     * This is the default behavior when field_schema is not configured.
     */
    private void createTableFromSource(TablePath tablePath, CatalogTable catalogTable) {
        log.info("Creating collection from source schema");

        Map<String, String> options = catalogTable.getOptions();
        TableSchema tableSchema = catalogTable.getTableSchema();
        List<CreateCollectionReq.FieldSchema> fieldSchemaList = new ArrayList<>();
        Gson gson = new GsonBuilder().setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();

        if ((tableSchema.getPrimaryKey() == null || tableSchema.getPrimaryKey().getColumnNames().size() > 1)) {
            CreateCollectionReq.FieldSchema fieldSchema = CreateCollectionReq.FieldSchema.builder()
                    .name("Auto_id")
                    .isPrimaryKey(true)
                    .autoID(true)
                    .dataType(DataType.Int64)
                    .build();
            fieldSchemaList.add(fieldSchema);
        }

        // Convert all source columns to field schemas (skip struct fields)
        for (Column column : tableSchema.getColumns()) {
            if (column.getOptions() != null
                    && column.getOptions().containsKey(CommonOptions.METADATA.getName())
                    && Boolean.TRUE.equals(column.getOptions().get(CommonOptions.METADATA.getName()))) {
                // skip dynamic field
                continue;
            }

            // Check if this is an Array[Struct] field
            boolean isArrayStruct = column.getOptions() != null
                    && column.getOptions().containsKey(MilvusConstants.STRUCT_FIELDS);

            if (!isArrayStruct && !ArrayType.of(ArrayType.FLOAT_ARRAY_TYPE).equals(column.getDataType())) {
                // Regular field - add to fieldSchemaList
                CreateCollectionReq.FieldSchema fieldSchema = MilvusSchemaConverter.convertToFieldType(
                        column,
                        tableSchema.getPrimaryKey());
                fieldSchemaList.add(fieldSchema);
            }
        }

        // Extract struct fields from columns and merge with config
        List<CreateCollectionReq.StructFieldSchema> structFieldsList = getStructFieldsFromColumnsAndConfig(
                catalogTable, gson);

        // Create collection with source schema
        createCollection(tablePath, catalogTable, fieldSchemaList, structFieldsList);
    }

    /**
     * Common logic to create a Milvus collection with the given field schema list
     * and struct fields.
     * Pattern: Use settings from source first, then override with sink config if
     * provided.
     */
    private void createCollection(TablePath tablePath, CatalogTable catalogTable,
            List<CreateCollectionReq.FieldSchema> fieldSchemaList,
            List<CreateCollectionReq.StructFieldSchema> structFields) {
        Map<String, String> options = catalogTable.getOptions();
        Gson gson = new GsonBuilder().setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();

        // 1. Enable Dynamic Field - source first, then config override
        Boolean enableDynamicField = getEnableDynamicField(options);

        // 2. Consistency Level - source first, then config override
        ConsistencyLevel consistencyLevel = getConsistencyLevel(options);

        // 3. Collection Description - source first, then config override
        String collectionDescription = getCollectionDescription(tablePath, catalogTable);

        // 4. Timezone - source first, then config override
        Map<String, String> properties = new HashMap<>();
        String timezone = getTimezone(options);
        if (timezone != null) {
            properties.put("timezone", timezone);
        }

        // 5. Function List - source first, then merge/add from config
        List<CreateCollectionReq.Function> functionList = getFunctionList(options, gson);

        // 6. Struct Fields - passed from caller (already collected from source/config)
        log.info("Creating collection with {} struct fields", structFields.size());

        // 7. Shard Number - source first, then config override (handled later in
        // createCollectionReq)
        // Build collection schema
        CreateCollectionReq.CollectionSchema collectionSchema = CreateCollectionReq.CollectionSchema.builder()
                .fieldSchemaList(fieldSchemaList)
                .enableDynamicField(enableDynamicField)
                .functionList(functionList)
                .structFields(structFields)
                .build();
        // Build create collection request
        CreateCollectionReq createCollectionReq = CreateCollectionReq.builder()
                .collectionName(tablePath.getTableName())
                .description(collectionDescription)
                .collectionSchema(collectionSchema)
                .enableDynamicField(enableDynamicField)
                .consistencyLevel(consistencyLevel)
                .properties(properties)
                .build();

        // Set shard number - source first, then config override
        Integer shardNum = getShardNum(options);
        if (shardNum != null) {
            createCollectionReq.setNumShards(shardNum);
        }

        Integer partitionNum = getPartitionNum(options);
        if (partitionNum != null) {
            createCollectionReq.setNumPartitions(partitionNum);
        }
        int retry = 5;
        while (retry > 0) {
            try {
                client.createCollection(createCollectionReq);
                TimeUnit.SECONDS.sleep(5);
                break;
            } catch (Exception e) {
                log.error("create collection failed, retry: {}", retry);
                retry--;
                if (retry == 0) {
                    throw new MilvusConnectorException(MilvusConnectionErrorCode.CREATE_COLLECTION_ERROR,
                            e.getMessage());
                }
                try {
                    TimeUnit.SECONDS.sleep(1);
                } catch (InterruptedException interruptedException) {
                    log.error("sleep failed", interruptedException);
                }
            }
        }
    }

    private Object convertDefault(Integer dataType, Object defaultValue) {
        if (defaultValue == null || defaultValue.toString().isEmpty()) {
            return null;
        }
        DataType dataTypeEnum = DataType.forNumber(dataType);
        try {
            switch (dataTypeEnum) {
                case Int8:
                case Int16:
                    return Short.valueOf(defaultValue.toString());
                case Int32:
                    return Integer.valueOf(defaultValue.toString());
                case Int64:
                    return Long.valueOf(defaultValue.toString());
                case Bool:
                    return Boolean.valueOf(defaultValue.toString());
                case Float:
                    return Float.valueOf(defaultValue.toString());
                case Double:
                    return Double.valueOf(defaultValue.toString());
                case Text:
                case VarChar:
                case String:
                    return defaultValue.toString();
                case JSON:
                    return defaultValue.toString();
                case Struct:
                    // Struct type - handle as JSON string
                    if (defaultValue instanceof String) {
                        return defaultValue.toString();
                    } else {
                        // Convert object to JSON string
                        Gson gson = new GsonBuilder().setObjectToNumberStrategy(ToNumberPolicy.LONG_OR_DOUBLE).create();
                        return gson.toJson(defaultValue);
                    }
                case Geometry:
                    // Geometry type doesn't support default values in Milvus
                    log.warn("GEOMETRY type does not support default values, ignoring default value: {}", defaultValue);
                    return null;
                case Timestamptz:
                    // Timestamptz expects Long (Unix timestamp in microseconds)
                    if (defaultValue instanceof Long) {
                        return defaultValue;
                    } else {
                        try {
                            // Try to parse as timestamp string and convert to microseconds
                            java.sql.Timestamp ts = java.sql.Timestamp.valueOf(defaultValue.toString());
                            return ts.getTime() * 1000;
                        } catch (Exception e) {
                            log.error("Failed to convert TIMESTAMP default value: {}", defaultValue);
                            return null;
                        }
                    }
                default:
                    return defaultValue;
            }
        } catch (Exception e) {
            log.error("convert default value failed, dataType: {}, defaultValue: {}", dataTypeEnum, defaultValue);
            // if the default value is not valid, return null
            return null;
        }
    }

    /**
     * Create a field schema entirely from MilvusFieldSchema config.
     * This is used when field_schema is supplied - all field definitions come from
     * config.
     */
    CreateCollectionReq.FieldSchema createFieldSchemaFromConfig(MilvusFieldSchema milvusFieldSchema) {
        // Validate that data_type is provided
        if (milvusFieldSchema.getDataType() == null) {
            throw new MilvusConnectorException(
                    MilvusConnectionErrorCode.CREATE_COLLECTION_ERROR,
                    "data_type is required in field_schema for field: " + milvusFieldSchema.getEffectiveFieldName());
        }

        CreateCollectionReq.FieldSchema fieldSchema = CreateCollectionReq.FieldSchema.builder()
                .name(milvusFieldSchema.getEffectiveFieldName())
                .dataType(DataType.forNumber(milvusFieldSchema.getDataType()))
                .build();

        if (StringUtils.isNotEmpty(milvusFieldSchema.getDescription())) {
            fieldSchema.setDescription(milvusFieldSchema.getDescription());
        }

        // Set element type for Array fields
        if (milvusFieldSchema.getElementType() != null) {
            fieldSchema.setElementType(DataType.forNumber(milvusFieldSchema.getElementType()));
        }

        // Set max capacity for Array fields
        if (milvusFieldSchema.getMaxCapacity() != null && milvusFieldSchema.getMaxCapacity() != 0) {
            fieldSchema.setMaxCapacity(milvusFieldSchema.getMaxCapacity());
        }

        // Set max length for VarChar/String fields
        if (milvusFieldSchema.getMaxLength() != null && milvusFieldSchema.getMaxLength() != 0) {
            fieldSchema.setMaxLength(milvusFieldSchema.getMaxLength());
        }

        // Set dimension for vector fields
        if (milvusFieldSchema.getDimension() != null && milvusFieldSchema.getDimension() != 0) {
            fieldSchema.setDimension(milvusFieldSchema.getDimension());
        }

        // Set nullable (default to true if not specified)
        if (milvusFieldSchema.getIsNullable() != null) {
            fieldSchema.setIsNullable(milvusFieldSchema.getIsNullable());
        }

        // Set default value if specified
        if (milvusFieldSchema.getDefaultValue() != null) {
            Object defaultValue = convertDefault(fieldSchema.getDataType().getCode(),
                    milvusFieldSchema.getDefaultValue());
            fieldSchema.setDefaultValue(defaultValue);
        }

        // Set primary key
        if (milvusFieldSchema.getIsPrimaryKey() != null && milvusFieldSchema.getIsPrimaryKey()) {
            fieldSchema.setIsPrimaryKey(true);
            // Set auto ID if specified
            if (milvusFieldSchema.getAutoId() != null) {
                fieldSchema.setAutoID(milvusFieldSchema.getAutoId());
            }
        }

        // Set partition key
        if (milvusFieldSchema.getIsPartitionKey() != null && milvusFieldSchema.getIsPartitionKey()) {
            fieldSchema.setIsPartitionKey(true);
        }

        // Set analyzer settings
        if (milvusFieldSchema.getEnableAnalyzer() != null && milvusFieldSchema.getEnableAnalyzer()) {
            fieldSchema.setEnableAnalyzer(true);
            if (milvusFieldSchema.getAnalyzerParams() != null) {
                fieldSchema.setAnalyzerParams(milvusFieldSchema.getAnalyzerParams());
            }
        }

        // Set match setting
        if (milvusFieldSchema.getEnableMatch() != null && milvusFieldSchema.getEnableMatch()) {
            fieldSchema.setEnableMatch(true);
        }

        // Note: struct fields are handled at CollectionSchema level, not individual
        // field level
        // See getStructFields() method

        return fieldSchema;
    }

    /**
     * Get enable_dynamic_field setting: source first, then config override
     */
    private Boolean getEnableDynamicField(Map<String, String> options) {
        // Default value
        Boolean enableDynamicField = true;

        // Use source value if available
        if (options.containsKey(MilvusConstants.ENABLE_DYNAMIC_FIELD)) {
            enableDynamicField = Boolean.valueOf(options.get(MilvusConstants.ENABLE_DYNAMIC_FIELD));
            log.debug("Using enable_dynamic_field from source: {}", enableDynamicField);
        }

        // Override with config value if provided
        if (config.get(ENABLE_DYNAMIC_FIELD) != null) {
            enableDynamicField = config.get(ENABLE_DYNAMIC_FIELD);
            log.debug("Overriding enable_dynamic_field with config: {}", enableDynamicField);
        }

        return enableDynamicField;
    }

    /**
     * Get consistency level: source first, then config override
     */
    private ConsistencyLevel getConsistencyLevel(Map<String, String> options) {
        // Default value
        ConsistencyLevel consistencyLevel = ConsistencyLevel.BOUNDED;

        // Use source value if available
        if (options.containsKey(MilvusConstants.CONSISTENCY_LEVEL)) {
            try {
                consistencyLevel = ConsistencyLevel
                        .valueOf(options.get(MilvusConstants.CONSISTENCY_LEVEL).toUpperCase());
                log.debug("Using consistency_level from source: {}", consistencyLevel);
            } catch (IllegalArgumentException e) {
                log.warn("Invalid consistency level from source: {}, using default BOUNDED",
                        options.get(MilvusConstants.CONSISTENCY_LEVEL));
            }
        }

        // Override with config value if provided
        if (config.get(MilvusSinkConfig.CONSISTENCY_LEVEL) != null) {
            consistencyLevel = config.get(MilvusSinkConfig.CONSISTENCY_LEVEL);
            log.debug("Overriding consistency_level with config: {}", consistencyLevel);
        }

        return consistencyLevel;
    }

    /**
     * Get collection description: source first, then config override
     */
    private String getCollectionDescription(TablePath tablePath, CatalogTable catalogTable) {
        // Default value
        String description = "";

        // Use source comment if available
        if (catalogTable.getComment() != null) {
            description = catalogTable.getComment();
            log.debug("Using description from source comment: {}", description);
        }

        // Override with config value if provided
        if (config.get(MilvusSinkConfig.COLLECTION_DESCRIPTION) != null
                && config.get(MilvusSinkConfig.COLLECTION_DESCRIPTION).containsKey(tablePath.getTableName())) {
            description = config.get(MilvusSinkConfig.COLLECTION_DESCRIPTION).get(tablePath.getTableName());
            log.debug("Overriding description with config: {}", description);
        }

        return description;
    }

    /**
     * Get function list: source first, then merge/add from config
     */
    private List<CreateCollectionReq.Function> getFunctionList(Map<String, String> options, Gson gson) {
        List<CreateCollectionReq.Function> functionList = new ArrayList<>();

        // Load functions from source if available
        if (options.containsKey(MilvusConstants.FUNCTION_LIST)) {
            String functionListStr = options.get(MilvusConstants.FUNCTION_LIST);
            if (StringUtils.isNotEmpty(functionListStr)
                    && !functionListStr.equals(MilvusConstants.EMPTY_JSON_ARRAY)) {
                Type functionListType = new TypeToken<List<CreateCollectionReq.Function>>() {
                }.getType();
                List<CreateCollectionReq.Function> functionsFromSource = gson.fromJson(functionListStr,
                        functionListType);
                if (functionsFromSource != null) {
                    functionList = functionsFromSource;
                    log.info("Loaded {} functions from source", functionsFromSource.size());
                }
            }
        }

        // Merge/add functions from config (additive, not override)
        if (config.get(MilvusSinkConfig.functionList) != null && !config.get(MilvusSinkConfig.functionList).isEmpty()) {
            List<Object> functionsFromConfigRaw = config.get(MilvusSinkConfig.functionList);
            Type functionListType = new TypeToken<List<CreateCollectionReq.Function>>() {
            }.getType();
            String functionListStr = gson.toJson(functionsFromConfigRaw);
            List<CreateCollectionReq.Function> functionsFromConfig = gson.fromJson(functionListStr,
                    functionListType);
            if (functionsFromConfig != null) {
                functionList = functionsFromConfig;
                log.info("Added {} functions from config, total: {}", functionsFromConfig.size(),
                        functionList.size());
            }
        }

        return functionList;
    }

    /**
     * Extract struct fields from columns and merge with struct_fields config.
     * This is used for both source schema and field_schema config scenarios.
     */
    private List<CreateCollectionReq.StructFieldSchema> getStructFieldsFromColumnsAndConfig(
            CatalogTable catalogTable, Gson gson) {
        List<CreateCollectionReq.StructFieldSchema> structFieldsList = new ArrayList<>();
        List<String> allowedStructFields = config.get(MilvusSinkConfig.structFieldsList);

        // 1. Extract struct fields from columns (source metadata)
        TableSchema tableSchema = catalogTable.getTableSchema();
        for (Column column : tableSchema.getColumns()) {
            if (ArrayType.of(ArrayType.FLOAT_ARRAY_TYPE).equals(column.getDataType())) {
                // With an explicit ordinary schema, include vector arrays only when selected as structs.
                if (fieldSchemaMap.isEmpty()
                        || (allowedStructFields != null && allowedStructFields.contains(column.getName()))) {
                    structFieldsList.add(MilvusSchemaConverter.convertVectorArrayToStructField(column));
                }
                continue;
            }
            if (column.getOptions() != null && column.getOptions().containsKey(MilvusConstants.STRUCT_FIELDS)) {
                String structFieldsJson = (String) column.getOptions().get(MilvusConstants.STRUCT_FIELDS);
                if (StringUtils.isNotEmpty(structFieldsJson)
                        && !structFieldsJson.equals(MilvusConstants.EMPTY_JSON_ARRAY)) {
                    // Parse the nested fields from the struct
                    Type nestedFieldsType = new TypeToken<List<CreateCollectionReq.FieldSchema>>() {
                    }.getType();
                    List<CreateCollectionReq.FieldSchema> nestedFields = gson.fromJson(structFieldsJson,
                            nestedFieldsType);

                    if (nestedFields != null && !nestedFields.isEmpty()) {
                        // Create a StructFieldSchema for this Array[Struct] field
                        CreateCollectionReq.StructFieldSchema structFieldSchema = CreateCollectionReq.StructFieldSchema
                                .builder()
                                .name(column.getName())
                                .nullable(column.isNullable())
                                .description(column.getComment() != null ? column.getComment() : "")
                                .fields(nestedFields)
                                .build();

                        // Set maxCapacity if available
                        if (column.getOptions().containsKey(MilvusConstants.MAX_CAPACITY)) {
                            Integer maxCapacity = (Integer) column.getOptions().get(MilvusConstants.MAX_CAPACITY);
                            structFieldSchema.setMaxCapacity(maxCapacity);
                        }

                        structFieldsList.add(structFieldSchema);
                        log.info("Extracted struct field from column: {} with {} nested fields",
                                column.getName(), nestedFields.size());
                    }
                }
            }
        }

        // 2. Filter struct fields based on struct_fields config (if specified)
        if (allowedStructFields != null && !allowedStructFields.isEmpty()) {
            // Filter to only include specified struct field names
            List<CreateCollectionReq.StructFieldSchema> filteredList = new ArrayList<>();
            for (CreateCollectionReq.StructFieldSchema structField : structFieldsList) {
                if (allowedStructFields.contains(structField.getName())) {
                    filteredList.add(structField);
                    log.info("Including struct field from config filter: {}", structField.getName());
                } else {
                    log.info("Excluding struct field not in config filter: {}", structField.getName());
                }
            }
            return filteredList;
        }

        // If struct_fields config is empty, include all struct fields from source
        return structFieldsList;
    }

    /**
     * Get shard number: source first, then config override
     */
    private Integer getShardNum(Map<String, String> options) {
        Integer shardNum = null;

        // Use source value if available
        if (StringUtils.isNotEmpty(options.get(MilvusConstants.SHARDS_NUM))) {
            try {
                shardNum = Integer.parseInt(options.get(MilvusConstants.SHARDS_NUM));
                log.debug("Using shard_num from source: {}", shardNum);
            } catch (NumberFormatException e) {
                log.warn("Invalid shard_num from source: {}", options.get(MilvusConstants.SHARDS_NUM));
            }
        }

        // Override with config value if provided
        if (config.get(MilvusSinkConfig.SHARDS_NUM) != null) {
            shardNum = config.get(MilvusSinkConfig.SHARDS_NUM);
            log.debug("Overriding shard_num with config: {}", shardNum);
        }

        return shardNum;
    }

    /**
     * Get partition number: source first, then config override.
     */
    Integer getPartitionNum(Map<String, String> options) {
        Integer partitionNum = null;

        if (StringUtils.isNotEmpty(options.get(MilvusConstants.PARTITION_NUM))) {
            try {
                partitionNum = Integer.parseInt(options.get(MilvusConstants.PARTITION_NUM));
                log.debug("Using partition_num from source: {}", partitionNum);
            } catch (NumberFormatException e) {
                log.warn("Invalid partition_num from source: {}", options.get(MilvusConstants.PARTITION_NUM));
            }
        }

        if (config.get(MilvusSinkConfig.PARTITION_NUM) != null) {
            partitionNum = config.get(MilvusSinkConfig.PARTITION_NUM);
            log.debug("Overriding partition_num with config: {}", partitionNum);
        }

        return partitionNum;
    }

    private String getTimezone(Map<String, String> options) {
        String timezone = null;

        // Use source value if available
        if (options.containsKey(MilvusConstants.TIMEZONE)) {
            timezone = options.get(MilvusConstants.TIMEZONE);
            log.debug("Using timezone from source: {}", timezone);
        }

        // Override with config value if provided
        if (config.get(MilvusSinkConfig.TIMEZONE) != null) {
            timezone = config.get(MilvusSinkConfig.TIMEZONE);
            log.debug("Overriding timezone with config: {}", timezone);
        }

        return timezone;
    }
}
