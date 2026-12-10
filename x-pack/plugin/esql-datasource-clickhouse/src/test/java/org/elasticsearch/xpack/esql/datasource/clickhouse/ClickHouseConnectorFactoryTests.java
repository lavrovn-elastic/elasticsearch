/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;
import org.elasticsearch.xpack.esql.datasources.spi.QueryRequest;
import org.elasticsearch.xpack.esql.datasources.spi.Split;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;

public class ClickHouseConnectorFactoryTests extends ESTestCase {

    private final ClickHouseConnectorFactory factory = new ClickHouseConnectorFactory();

    public void testHandlesClickHouseLocations() {
        assertEquals("clickhouse", factory.type());
        assertTrue(factory.canHandle("clickhouse://events"));
        assertTrue(factory.canHandle("clickhouse://logs/events"));
        assertFalse(factory.canHandle("s3://bucket/events.parquet"));
    }

    public void testValidateConfigAcceptsSchemaResolutionAndFrameworkKeys() {
        factory.validateConfig(
            "clickhouse://events",
            Map.of(
                ExternalSourceResolver.CONFIG_SCHEMA_RESOLUTION,
                "first_file_wins",
                ExternalSourceResolver.DATASOURCE_CONFIG_KEY,
                Map.of()
            )
        );
    }

    public void testValidateConfigRejectsUnknownKeys() {
        expectThrows(RuntimeException.class, () -> factory.validateConfig("clickhouse://events", Map.of("query", "SELECT 1")));
    }

    public void testExecuteRejectsColumnsOutsideTheResolvedSchema() throws Exception {
        Map<String, Object> config = Map.of(
            ExternalSourceResolver.DATASOURCE_CONFIG_KEY,
            Map.of("url", "http://localhost:1"),
            ClickHouseConnectorFactory.COLUMN_TYPES_KEY,
            Map.of("level", "String")
        );
        Attribute injected = new ReferenceAttribute(Source.EMPTY, null, "secret", DataType.KEYWORD, Nullability.TRUE, null, false);
        QueryRequest request = new QueryRequest("clickhouse://events", List.of("secret"), List.of(injected), config, 1000, 10, null);
        try (var connector = factory.open(config)) {
            IllegalStateException e = expectThrows(IllegalStateException.class, () -> connector.execute(request, Split.SINGLE));
            assertThat(e.getMessage(), containsString("[secret]"));
        }
    }

    public void testExecuteNeedsTheResolvedSchema() throws Exception {
        Map<String, Object> config = Map.of(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, Map.of("url", "http://localhost:1"));
        QueryRequest request = new QueryRequest("clickhouse://events", List.of(), List.of(), config, 1000, 10, null);
        try (var connector = factory.open(config)) {
            expectThrows(IllegalStateException.class, () -> connector.execute(request, Split.SINGLE));
        }
    }
}
