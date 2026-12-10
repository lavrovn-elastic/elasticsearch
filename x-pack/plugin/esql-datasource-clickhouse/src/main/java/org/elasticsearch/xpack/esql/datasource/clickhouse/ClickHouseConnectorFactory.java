/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.spi.ConfigKeyValidator;
import org.elasticsearch.xpack.esql.datasources.spi.Connector;
import org.elasticsearch.xpack.esql.datasources.spi.ConnectorFactory;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

final class ClickHouseConnectorFactory implements ConnectorFactory {

    static final String TARGET_KEY = "target";
    static final String COLUMN_TYPES_KEY = "clickhouse_column_types";
    static final String COLUMN_NAMES_KEY = "clickhouse_column_names";

    private static final Set<String> QUERY_KEYS = Set.of(
        ExternalSourceResolver.CONFIG_SCHEMA_RESOLUTION,
        ClickHouseDatasetSettings.TIMESTAMP_COLUMN
    );

    @Override
    public String type() {
        return ClickHouseTable.SCHEME;
    }

    @Override
    public boolean canHandle(String location) {
        return ClickHouseTable.isClickHouseLocation(location);
    }

    @Override
    public void validateConfig(String location, Map<String, Object> config) {
        ConfigKeyValidator.check(config, List.of(QUERY_KEYS));
    }

    @Override
    public SourceMetadata resolveMetadata(String location, Map<String, Object> config) {
        ClickHouseTable table = ClickHouseTable.parse(location);
        ClickHouseConnection connection = ClickHouseConnection.fromConfig(config);
        String qualifiedName = table.qualifiedName(connection.database());
        List<Map<String, Object>> described;
        try (ClickHouseHttpClient client = new ClickHouseHttpClient(connection)) {
            described = client.describe(qualifiedName);
        } catch (IOException e) {
            throw new IllegalStateException(
                "could not read the columns of [" + qualifiedName + "] from ClickHouse at [" + connection.url() + "]",
                e
            );
        }

        String timestampColumn = ClickHouseDatasetSettings.timestampColumn(config);
        List<Attribute> attributes = new ArrayList<>(described.size());
        Map<String, String> columnTypes = new LinkedHashMap<>();
        Map<String, String> renamed = new LinkedHashMap<>();
        for (Map<String, Object> column : described) {
            String name = Objects.toString(column.get("name"), null);
            String clickHouseType = Objects.toString(column.get("type"), null);
            if (name == null || clickHouseType == null || "EPHEMERAL".equals(column.get("default_type"))) {
                continue;
            }
            ClickHouseTypeMapping.ColumnMapping mapping = ClickHouseTypeMapping.forType(clickHouseType);
            String esqlName = name;
            if (name.equals(timestampColumn)) {
                checkTimestampType(timestampColumn, clickHouseType, mapping, qualifiedName);
                esqlName = ClickHouseDatasetSettings.TIMESTAMP_FIELD;
                renamed.put(esqlName, name);
            } else if (timestampColumn != null && name.equals(ClickHouseDatasetSettings.TIMESTAMP_FIELD)) {
                throw new IllegalArgumentException(
                    "ClickHouse table ["
                        + qualifiedName
                        + "] already has a ["
                        + ClickHouseDatasetSettings.TIMESTAMP_FIELD
                        + "] column; remove ["
                        + ClickHouseDatasetSettings.TIMESTAMP_COLUMN
                        + "] from the dataset"
                );
            }
            attributes.add(new ReferenceAttribute(Source.EMPTY, null, esqlName, mapping.dataType(), Nullability.TRUE, null, false));
            columnTypes.put(esqlName, clickHouseType);
        }
        if (timestampColumn != null && renamed.isEmpty()) {
            throw new IllegalArgumentException(
                "ClickHouse table ["
                    + qualifiedName
                    + "] has no column ["
                    + timestampColumn
                    + "], set as the dataset's ["
                    + ClickHouseDatasetSettings.TIMESTAMP_COLUMN
                    + "]"
            );
        }
        if (attributes.isEmpty()) {
            throw new IllegalArgumentException("ClickHouse table [" + qualifiedName + "] has no columns that can be read");
        }
        Map<String, Object> resolvedConfig = Map.of(TARGET_KEY, location, COLUMN_TYPES_KEY, columnTypes, COLUMN_NAMES_KEY, renamed);
        return new SimpleSourceMetadata(attributes, ClickHouseTable.SCHEME, location, null, null, null, resolvedConfig);
    }

    private static void checkTimestampType(
        String column,
        String clickHouseType,
        ClickHouseTypeMapping.ColumnMapping mapping,
        String qualifiedName
    ) {
        if (mapping.dataType() != DataType.DATETIME && mapping.dataType() != DataType.DATE_NANOS) {
            throw new IllegalArgumentException(
                "the dataset's ["
                    + ClickHouseDatasetSettings.TIMESTAMP_COLUMN
                    + "] must be a Date, DateTime or DateTime64 column, but ["
                    + column
                    + "] of ["
                    + qualifiedName
                    + "] is ["
                    + clickHouseType
                    + "]"
            );
        }
    }

    @Override
    public Connector open(Map<String, Object> config) {
        return new ClickHouseConnector(ClickHouseConnection.fromConfig(config));
    }

    @Override
    public void testConnection(Map<String, Object> config) throws IOException {
        try (ClickHouseHttpClient client = new ClickHouseHttpClient(ClickHouseConnection.fromConfig(config))) {
            client.ping();
        }
    }
}
