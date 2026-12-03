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

package org.apache.seatunnel.connectors.seatunnel.milvus.source.utils;

import com.google.gson.Gson;
import com.google.gson.JsonObject;
import io.milvus.response.QueryResultsWrapper;
import io.milvus.v2.common.DataType;
import io.milvus.v2.service.collection.request.CreateCollectionReq;
import org.apache.seatunnel.api.table.catalog.Column;
import org.apache.seatunnel.api.table.catalog.PhysicalColumn;
import org.apache.seatunnel.api.table.catalog.TableSchema;
import org.apache.seatunnel.api.table.type.ArrayType;
import org.apache.seatunnel.api.table.type.BasicType;
import static org.apache.seatunnel.api.table.type.BasicType.STRING_TYPE;
import org.apache.seatunnel.api.table.type.RowKind;
import org.apache.seatunnel.api.table.type.SeaTunnelDataType;
import org.apache.seatunnel.api.table.type.SeaTunnelRow;
import org.apache.seatunnel.api.table.type.SeaTunnelRowType;
import org.apache.seatunnel.api.table.type.SqlType;
import org.apache.seatunnel.api.table.type.VectorType;
import org.apache.seatunnel.api.table.type.GeometryType;
import org.apache.seatunnel.api.table.type.LocalTimeType;
import org.apache.seatunnel.api.table.type.CommonOptions;
import org.apache.seatunnel.common.exception.CommonErrorCode;
import org.apache.seatunnel.common.utils.BufferUtils;
import org.apache.seatunnel.connectors.seatunnel.milvus.common.MilvusConstants;
import org.apache.seatunnel.connectors.seatunnel.milvus.exception.MilvusConnectorException;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class MilvusSourceConverter {
    private final List<String> existField;
    private Gson gson = new Gson();

    public MilvusSourceConverter(TableSchema tableSchema) {
        this.existField = tableSchema.getColumns().stream()
                .filter(
                        column -> column.getOptions() == null
                                || !column.getOptions()
                                        .containsValue(CommonOptions.METADATA))
                .map(Column::getName)
                .collect(Collectors.toList());
    }

    public SeaTunnelRow convertToSeaTunnelRow(
            QueryResultsWrapper.RowRecord record, TableSchema tableSchema, String collectionName,
            String partitionName) {
        // get field names and types
        SeaTunnelRowType typeInfo = tableSchema.toPhysicalRowDataType();
        String[] fieldNames = typeInfo.getFieldNames();

        Object[] seatunnelField = new Object[typeInfo.getTotalFields()];
        // get field values from source milvus
        Map<String, Object> fieldValuesMap = record.getFieldValues();
        // filter dynamic field
        JsonObject dynamicField = convertDynamicField(fieldValuesMap);

        for (int fieldIndex = 0; fieldIndex < typeInfo.getTotalFields(); fieldIndex++) {
            if (fieldNames[fieldIndex].equals(CommonOptions.METADATA.getName())) {
                seatunnelField[fieldIndex] = dynamicField.toString();
                continue;
            }
            SeaTunnelDataType<?> seaTunnelDataType = typeInfo.getFieldType(fieldIndex);
            String fieldName = fieldNames[fieldIndex];
            Object filedValues = fieldValuesMap.get(fieldName);
            if (filedValues == null) {
                seatunnelField[fieldIndex] = null;
                continue;
            }
            switch (seaTunnelDataType.getSqlType()) {
                case STRING:
                    seatunnelField[fieldIndex] = filedValues.toString();
                    break;
                case BOOLEAN:
                    if (filedValues instanceof Boolean) {
                        seatunnelField[fieldIndex] = filedValues;
                    } else {
                        seatunnelField[fieldIndex] = Boolean.valueOf(filedValues.toString());
                    }
                    break;
                case TINYINT:
                    if (filedValues instanceof Byte) {
                        seatunnelField[fieldIndex] = filedValues;
                    } else {
                        seatunnelField[fieldIndex] = Byte.parseByte(filedValues.toString());
                    }
                    break;
                case SMALLINT:
                    if (filedValues instanceof Short) {
                        seatunnelField[fieldIndex] = filedValues;
                    } else {
                        seatunnelField[fieldIndex] = Short.parseShort(filedValues.toString());
                    }
                    break;
                case INT:
                    if (filedValues instanceof Integer) {
                        seatunnelField[fieldIndex] = filedValues;
                    } else {
                        seatunnelField[fieldIndex] = Integer.valueOf(filedValues.toString());
                    }
                    break;
                case BIGINT:
                    if (filedValues instanceof Long) {
                        seatunnelField[fieldIndex] = filedValues;
                    } else {
                        seatunnelField[fieldIndex] = Long.parseLong(filedValues.toString());
                    }
                    break;
                case FLOAT:
                    if (filedValues instanceof Float) {
                        seatunnelField[fieldIndex] = filedValues;
                    } else {
                        seatunnelField[fieldIndex] = Float.parseFloat(filedValues.toString());
                    }
                    break;
                case DOUBLE:
                    if (filedValues instanceof Double) {
                        seatunnelField[fieldIndex] = filedValues;
                    } else {
                        seatunnelField[fieldIndex] = Double.parseDouble(filedValues.toString());
                    }
                    break;
                case ARRAY:
                    if (filedValues instanceof List) {
                        List<?> list = (List<?>) filedValues;
                        ArrayType<?, ?> arrayType = (ArrayType<?, ?>) seaTunnelDataType;
                        SqlType elementType = arrayType.getElementType().getSqlType();
                        // Check if array elements are JSON/Struct
                        Boolean isJsonArray = false;
                        String currentFieldName = fieldNames[fieldIndex];
                        if (currentFieldName != null) {
                            Column column = tableSchema.getColumns().stream()
                                    .filter(col -> col.getName().equals(currentFieldName))
                                    .findFirst()
                                    .orElse(null);
                            if (column != null && column.getOptions() != null) {
                                isJsonArray = (Boolean) column.getOptions().get(CommonOptions.JSON.getName());
                            }
                        }
                        if (Boolean.TRUE.equals(isJsonArray)) {
                            // Handle Array[Struct/JSON] - convert each element to JSON string
                            String[] jsonArrays = new String[list.size()];
                            for (int i = 0; i < list.size(); i++) {
                                jsonArrays[i] = gson.toJson(list.get(i));
                            }
                            seatunnelField[fieldIndex] = jsonArrays;
                            break;
                        }
                        switch (elementType) {
                            case STRING:
                                String[] arrays = new String[list.size()];
                                for (int i = 0; i < list.size(); i++) {
                                    arrays[i] = list.get(i).toString();
                                }
                                seatunnelField[fieldIndex] = arrays;
                                break;
                            case BOOLEAN:
                                Boolean[] booleanArrays = new Boolean[list.size()];
                                for (int i = 0; i < list.size(); i++) {
                                    booleanArrays[i] = Boolean.valueOf(list.get(i).toString());
                                }
                                seatunnelField[fieldIndex] = booleanArrays;
                                break;
                            case TINYINT:
                                Byte[] byteArrays = new Byte[list.size()];
                                for (int i = 0; i < list.size(); i++) {
                                    byteArrays[i] = Byte.parseByte(list.get(i).toString());
                                }
                                seatunnelField[fieldIndex] = byteArrays;
                                break;
                            case SMALLINT:
                                Short[] shortArrays = new Short[list.size()];
                                for (int i = 0; i < list.size(); i++) {
                                    shortArrays[i] = Short.parseShort(list.get(i).toString());
                                }
                                seatunnelField[fieldIndex] = shortArrays;
                                break;
                            case INT:
                                Integer[] intArrays = new Integer[list.size()];
                                for (int i = 0; i < list.size(); i++) {
                                    intArrays[i] = Integer.valueOf(list.get(i).toString());
                                }
                                seatunnelField[fieldIndex] = intArrays;
                                break;
                            case BIGINT:
                                Long[] longArrays = new Long[list.size()];
                                for (int i = 0; i < list.size(); i++) {
                                    longArrays[i] = Long.parseLong(list.get(i).toString());
                                }
                                seatunnelField[fieldIndex] = longArrays;
                                break;
                            case FLOAT:
                                Float[] floatArrays = new Float[list.size()];
                                for (int i = 0; i < list.size(); i++) {
                                    floatArrays[i] = ((Number) list.get(i)).floatValue();
                                }
                                seatunnelField[fieldIndex] = floatArrays;
                                break;
                            case DOUBLE:
                                Double[] doubleArrays = new Double[list.size()];
                                for (int i = 0; i < list.size(); i++) {
                                    doubleArrays[i] = ((Number) list.get(i)).doubleValue();
                                }
                                seatunnelField[fieldIndex] = doubleArrays;
                                break;
                            default:
                                throw new MilvusConnectorException(
                                        CommonErrorCode.UNSUPPORTED_DATA_TYPE,
                                        "Unexpected array value: " + filedValues);
                        }
                    } else {
                        throw new MilvusConnectorException(
                                CommonErrorCode.UNSUPPORTED_DATA_TYPE,
                                "Unexpected array value: " + filedValues);
                    }
                    break;
                case FLOAT_VECTOR:
                    if (filedValues instanceof List) {
                        List list = (List) filedValues;
                        Float[] arrays = new Float[list.size()];
                        // Boxed Floats from the SDK: skip the per-element string round-trip.
                        for (int i = 0; i < list.size(); i++) {
                            arrays[i] = ((Number) list.get(i)).floatValue();
                        }
                        seatunnelField[fieldIndex] = BufferUtils.toByteBuffer(arrays);
                        break;
                    } else {
                        throw new MilvusConnectorException(
                                CommonErrorCode.UNSUPPORTED_DATA_TYPE,
                                "Unexpected vector value: " + filedValues);
                    }
                case BINARY_VECTOR:
                case INT8_VECTOR:
                case FLOAT16_VECTOR:
                case BFLOAT16_VECTOR:
                    if (filedValues instanceof ByteBuffer) {
                        seatunnelField[fieldIndex] = filedValues;
                        break;
                    } else {
                        throw new MilvusConnectorException(
                                CommonErrorCode.UNSUPPORTED_DATA_TYPE,
                                "Unexpected vector value: " + filedValues);
                    }
                case SPARSE_FLOAT_VECTOR:
                    if (filedValues instanceof Map || filedValues == null) {
                        seatunnelField[fieldIndex] = filedValues;
                        break;
                    } else {
                        throw new MilvusConnectorException(
                                CommonErrorCode.UNSUPPORTED_DATA_TYPE,
                                "Unexpected vector value: " + filedValues);
                    }
                case GEOMETRY:
                    seatunnelField[fieldIndex] = filedValues;
                    break;
                case TIMESTAMP:
                    // Support ISO8601 string or other format, pass directly to sink
                    seatunnelField[fieldIndex] = filedValues.toString();
                    break;
                default:
                    throw new MilvusConnectorException(
                            CommonErrorCode.UNSUPPORTED_DATA_TYPE,
                            "Unexpected value: " + seaTunnelDataType.getSqlType().name());
            }
        }

        SeaTunnelRow seaTunnelRow = new SeaTunnelRow(seatunnelField);
        seaTunnelRow.setTableId(collectionName + "_" + partitionName);
        seaTunnelRow.setPartitionName(partitionName);
        seaTunnelRow.setRowKind(RowKind.INSERT);
        return seaTunnelRow;
    }

    public static PhysicalColumn convertColumn(CreateCollectionReq.FieldSchema fieldSchema) {
        DataType dataType = fieldSchema.getDataType();
        PhysicalColumn.PhysicalColumnBuilder builder = PhysicalColumn.builder();
        builder.name(fieldSchema.getName());
        builder.sourceType(dataType.name());
        builder.comment(fieldSchema.getDescription());
        Boolean isNullable = fieldSchema.getIsNullable();
        builder.nullable(Boolean.TRUE.equals(isNullable));
        Map<String, Object> optionsMap = new HashMap<>();
        optionsMap.put(MilvusConstants.IS_NULLABLE, isNullable);
        optionsMap.put(MilvusConstants.DEFAULT_VALUE, fieldSchema.getDefaultValue());
        if (fieldSchema.getAutoID() != null) {
            optionsMap.put(MilvusConstants.AUTO_ID, fieldSchema.getAutoID());
        }
        if (Boolean.TRUE.equals(fieldSchema.getIsPartitionKey())) {
            optionsMap.put(MilvusConstants.IS_PARTITION_KEY, true);
        }

        switch (dataType) {
            case Bool:
                builder.dataType(BasicType.BOOLEAN_TYPE);
                break;
            case Int8:
                builder.dataType(BasicType.BYTE_TYPE);
                break;
            case Int16:
                builder.dataType(BasicType.SHORT_TYPE);
                break;
            case Int32:
                builder.dataType(BasicType.INT_TYPE);
                break;
            case Int64:
                builder.dataType(BasicType.LONG_TYPE);
                break;
            case Float:
                builder.dataType(BasicType.FLOAT_TYPE);
                break;
            case Double:
                builder.dataType(BasicType.DOUBLE_TYPE);
                break;
            case Text:
            case VarChar:
                builder.dataType(BasicType.STRING_TYPE);
                if (dataType == DataType.Text) {
                    optionsMap.put(
                            MilvusConstants.MILVUS_DATA_TYPE, DataType.Text.getCode());
                } else {
                    optionsMap.put(MilvusConstants.MAX_LENGTH, fieldSchema.getMaxLength());
                }
                if (fieldSchema.getEnableAnalyzer() != null) {
                    optionsMap.put(MilvusConstants.ENABLE_ANALYZER, fieldSchema.getEnableAnalyzer());
                }
                if (fieldSchema.getEnableMatch() != null) {
                    optionsMap.put(MilvusConstants.ENABLE_MATCH, fieldSchema.getEnableMatch());
                }
                if (fieldSchema.getAnalyzerParams() != null && !fieldSchema.getAnalyzerParams().isEmpty()) {
                    com.google.gson.Gson gson = new com.google.gson.Gson();
                    optionsMap.put(MilvusConstants.ANALYZER_PARAMS, gson.toJson(fieldSchema.getAnalyzerParams()));
                }
                if (fieldSchema.getMultiAnalyzerParams() != null && !fieldSchema.getMultiAnalyzerParams().isEmpty()) {
                    com.google.gson.Gson gson = new com.google.gson.Gson();
                    optionsMap.put(MilvusConstants.MULTI_ANALYZER_PARAMS,
                            gson.toJson(fieldSchema.getMultiAnalyzerParams()));
                }
                break;
            case String:
                builder.dataType(BasicType.STRING_TYPE);
                break;
            case JSON:
                builder.dataType(STRING_TYPE);
                optionsMap.put(CommonOptions.JSON.getName(), true);
                break;
            case Array:

                DataType elementType = fieldSchema.getElementType();
                if (elementType == DataType.Bool) {
                    builder.dataType(ArrayType.BOOLEAN_ARRAY_TYPE);
                } else if (elementType == DataType.Int8) {
                    builder.dataType(ArrayType.BYTE_ARRAY_TYPE);
                } else if (elementType == DataType.Int16) {
                    builder.dataType(ArrayType.SHORT_ARRAY_TYPE);
                } else if (elementType == DataType.Int32) {
                    builder.dataType(ArrayType.INT_ARRAY_TYPE);
                } else if (elementType == DataType.Int64) {
                    builder.dataType(ArrayType.LONG_ARRAY_TYPE);
                } else if (elementType == DataType.Float) {
                    builder.dataType(ArrayType.FLOAT_ARRAY_TYPE);
                } else if (elementType == DataType.Double) {
                    builder.dataType(ArrayType.DOUBLE_ARRAY_TYPE);
                } else if (elementType == DataType.VarChar) {
                    builder.dataType(ArrayType.STRING_ARRAY_TYPE);
                } else if (elementType == DataType.Struct) {
                    // Array[Struct] - map to Array[String] with JSON flag
                    builder.dataType(ArrayType.STRING_ARRAY_TYPE);
                    optionsMap.put(CommonOptions.JSON.getName(), true);
                    // Note: struct fields are extracted at schema level in
                    // MilvusSourceConnectorUtils
                } else {
                    builder.dataType(ArrayType.STRING_ARRAY_TYPE);
                }
                optionsMap.put(MilvusConstants.ELEMENT_TYPE, elementType.getCode());
                optionsMap.put(MilvusConstants.MAX_CAPACITY, fieldSchema.getMaxCapacity());
                optionsMap.put(MilvusConstants.MAX_LENGTH, fieldSchema.getMaxLength());

                break;
            case FloatVector:
                builder.dataType(VectorType.VECTOR_FLOAT_TYPE);
                builder.scale(fieldSchema.getDimension());
                break;
            case BinaryVector:
                builder.dataType(VectorType.VECTOR_BINARY_TYPE);
                builder.scale(fieldSchema.getDimension());
                break;
            case Int8Vector:
                builder.dataType(VectorType.VECTOR_INT8_TYPE);
                builder.scale(fieldSchema.getDimension());
                break;
            case SparseFloatVector:
                builder.dataType(VectorType.VECTOR_SPARSE_FLOAT_TYPE);
                break;
            case Float16Vector:
                builder.dataType(VectorType.VECTOR_FLOAT16_TYPE);
                builder.scale(fieldSchema.getDimension());
                break;
            case BFloat16Vector:
                builder.dataType(VectorType.VECTOR_BFLOAT16_TYPE);
                builder.scale(fieldSchema.getDimension());
                break;
            case Struct:
                // Handle Struct type - map to JSON
                builder.dataType(STRING_TYPE);
                optionsMap.put(CommonOptions.JSON.getName(), true);
                break;
            case Geometry:
                builder.dataType(org.apache.seatunnel.api.table.type.GeometryType.GEOMETRY_TYPE);
                break;
            case Timestamptz:
                builder.dataType(LocalTimeType.LOCAL_DATE_TIME_TYPE);
                break;
            default:
                throw new UnsupportedOperationException("Unsupported data type: " + dataType);
        }
        builder.options(optionsMap);
        return builder.build();
    }

    private JsonObject convertDynamicField(Map<String, Object> fieldValuesMap) {
        JsonObject dynamicField = new JsonObject();
        for (Map.Entry<String, Object> entry : fieldValuesMap.entrySet()) {
            if (!existField.contains(entry.getKey())) {
                dynamicField.add(entry.getKey(), gson.toJsonTree(entry.getValue()));
            }
        }
        return dynamicField;
    }

    /**
     * Convert StructFieldSchema to PhysicalColumn (Array[Struct] field)
     */
    public static PhysicalColumn convertStructFieldToColumn(CreateCollectionReq.StructFieldSchema structFieldSchema) {
        PhysicalColumn.PhysicalColumnBuilder builder = PhysicalColumn.builder();
        builder.name(structFieldSchema.getName());
        builder.sourceType("Array[Struct]");
        builder.nullable(Boolean.TRUE.equals(structFieldSchema.getNullable()));
        builder.comment(structFieldSchema.getDescription());

        // Map to Array[String] with JSON flag for SeaTunnel
        builder.dataType(ArrayType.STRING_ARRAY_TYPE);

        Map<String, Object> optionsMap = new HashMap<>();
        optionsMap.put(CommonOptions.JSON.getName(), true);
        optionsMap.put(MilvusConstants.ELEMENT_TYPE, DataType.Struct.getCode());
        optionsMap.put(MilvusConstants.IS_NULLABLE, structFieldSchema.getNullable());
        optionsMap.put(MilvusConstants.MAX_CAPACITY, structFieldSchema.getMaxCapacity());

        // Serialize the nested fields for sink reconstruction
        if (structFieldSchema.getFields() != null && !structFieldSchema.getFields().isEmpty()) {
            com.google.gson.Gson gson = new com.google.gson.Gson();
            optionsMap.put(MilvusConstants.STRUCT_FIELDS, gson.toJson(structFieldSchema.getFields()));
        }

        builder.options(optionsMap);
        return builder.build();
    }
}
