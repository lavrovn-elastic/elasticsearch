/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.datasources.spi.Connector;
import org.elasticsearch.xpack.esql.datasources.spi.QueryRequest;
import org.elasticsearch.xpack.esql.datasources.spi.ResultCursor;
import org.elasticsearch.xpack.esql.datasources.spi.Split;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class ClickHouseConnector implements Connector {

    private final ClickHouseConnection connection;
    private final ClickHouseHttpClient client;

    ClickHouseConnector(ClickHouseConnection connection) {
        this.connection = connection;
        this.client = new ClickHouseHttpClient(connection);
    }

    @Override
    public ResultCursor execute(QueryRequest request, Split split) {
        ClickHouseTable table = ClickHouseTable.parse(request.target());
        String qualifiedName = table.qualifiedName(connection.database());
        Map<String, String> resolvedTypes = stringMap(request.config(), ClickHouseConnectorFactory.COLUMN_TYPES_KEY);
        if (resolvedTypes == null) {
            throw new IllegalStateException("no resolved ClickHouse schema for [" + qualifiedName + "]");
        }
        Map<String, String> renamed = stringMap(request.config(), ClickHouseConnectorFactory.COLUMN_NAMES_KEY);
        Map<String, String> clickHouseNames = renamed == null ? Map.of() : renamed;
        List<ClickHouseSql.Column> columns = new ArrayList<>(request.attributes().size());
        for (Attribute attribute : request.attributes()) {
            String name = attribute.name();
            String clickHouseType = resolvedTypes.get(name);
            if (clickHouseType == null) {
                throw new IllegalStateException("column [" + name + "] is not in the schema resolved for [" + qualifiedName + "]");
            }
            columns.add(new ClickHouseSql.Column(clickHouseNames.getOrDefault(name, name), name, clickHouseType));
        }
        String sql = ClickHouseSql.select(qualifiedName, columns, request.rowLimit());
        InputStream body;
        try {
            body = client.query(sql);
        } catch (IOException e) {
            throw new UncheckedIOException("could not query [" + qualifiedName + "] on ClickHouse at [" + connection.url() + "]", e);
        }
        return new ClickHouseResultCursor(body, request.attributes(), request.blockFactory());
    }

    @Nullable
    private static Map<String, String> stringMap(@Nullable Map<String, Object> config, String key) {
        Object raw = config == null ? null : config.get(key);
        if (raw instanceof Map<?, ?> values) {
            Map<String, String> result = new LinkedHashMap<>();
            values.forEach((name, value) -> result.put(String.valueOf(name), String.valueOf(value)));
            return result;
        }
        return null;
    }

    @Override
    public void close() {
        client.close();
    }

    @Override
    public String toString() {
        return "ClickHouseConnector[" + connection + "]";
    }
}
