/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;

import java.net.URI;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;

public class ClickHouseConnectionTests extends ESTestCase {

    public void testReadsSettingsNestedUnderDatasource() {
        Map<String, Object> config = Map.of(
            ExternalSourceResolver.DATASOURCE_CONFIG_KEY,
            Map.of("url", "https://ch.example.com:8443", "username", "reader", "password", "s3cret", "database", "logs"),
            ExternalSourceResolver.CONFIG_SCHEMA_RESOLUTION,
            "first_file_wins"
        );
        ClickHouseConnection connection = ClickHouseConnection.fromConfig(config);
        assertEquals(URI.create("https://ch.example.com:8443"), connection.url());
        assertEquals("reader", connection.username());
        assertEquals("s3cret", connection.password());
        assertEquals("logs", connection.database());
    }

    public void testReadsFlatSettings() {
        ClickHouseConnection connection = ClickHouseConnection.fromConfig(Map.of("url", "http://localhost:8123"));
        assertEquals(URI.create("http://localhost:8123"), connection.url());
        assertEquals(ClickHouseConnection.DEFAULT_USER, connection.username());
        assertNull(connection.password());
        assertNull(connection.database());
    }

    public void testRequiresUrl() {
        expectThrows(IllegalArgumentException.class, () -> ClickHouseConnection.fromConfig(null));
        expectThrows(IllegalArgumentException.class, () -> ClickHouseConnection.fromConfig(Map.of("username", "reader")));
    }

    public void testToStringHidesPassword() {
        ClickHouseConnection connection = ClickHouseConnection.fromConfig(
            Map.of("url", "http://localhost:8123", "username", "reader", "password", "s3cret")
        );
        assertThat(connection.toString(), not(containsString("s3cret")));
        assertThat(connection.toString(), containsString("reader"));
    }
}
