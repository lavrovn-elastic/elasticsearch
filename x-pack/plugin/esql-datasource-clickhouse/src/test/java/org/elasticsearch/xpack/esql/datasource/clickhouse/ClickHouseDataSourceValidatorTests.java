/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.common.ValidationException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;

public class ClickHouseDataSourceValidatorTests extends ESTestCase {

    private final ClickHouseDataSourceValidator validator = new ClickHouseDataSourceValidator();

    private static Map<String, Object> settings(String url) {
        Map<String, Object> settings = new HashMap<>();
        settings.put("url", url);
        settings.put("username", "esql_reader");
        settings.put("password", "s3cret");
        settings.put("database", "logs");
        return settings;
    }

    public void testType() {
        assertEquals("clickhouse", validator.type());
    }

    public void testValidSettingsAreStoredWithPasswordAsSecret() {
        Map<String, DataSourceSetting> stored = validator.validateDatasource(settings("https://clickhouse.example.com:8443"));
        assertEquals(Set.of("url", "username", "password", "database"), stored.keySet());
        assertTrue(stored.get("password").secret());
        assertFalse(stored.get("url").secret());
        assertFalse(stored.get("username").secret());
        assertFalse(stored.get("database").secret());
    }

    public void testOnlyUrlIsRequired() {
        Map<String, DataSourceSetting> stored = validator.validateDatasource(Map.of("url", "http://localhost:8123"));
        assertEquals(Set.of("url"), stored.keySet());
    }

    public void testSecretFieldNames() {
        assertEquals(Set.of("password"), ClickHouseDataSourceConfiguration.secretFieldNames());
    }

    public void testRejectsMissingUrl() {
        ValidationException e = expectThrows(ValidationException.class, () -> validator.validateDatasource(Map.of()));
        assertThat(e.getMessage(), containsString("[url] is required"));
    }

    public void testRejectsBadUrls() {
        assertRejected("ftp://clickhouse.example.com", "must use http or https");
        assertRejected("https:///no-host", "must name a host");
        assertRejected("https://user:pw@clickhouse.example.com", "must not contain credentials");
        assertRejected("https://clickhouse.example.com/?user=x", "must not have a query string");
        assertRejected("https://clickhouse.example.com/#frag", "must not have a query string");
        assertRejected("not a url", "");
    }

    private void assertRejected(String url, String message) {
        ValidationException e = expectThrows(ValidationException.class, () -> validator.validateDatasource(Map.of("url", url)));
        assertThat(e.getMessage(), containsString(message));
    }

    public void testRejectsBlankUsernameAndBadDatabase() {
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("url", "http://localhost:8123", "username", " "))
        );
        assertThat(e.getMessage(), containsString("[username] must not be blank"));

        e = expectThrows(
            ValidationException.class,
            () -> validator.validateDatasource(Map.of("url", "http://localhost:8123", "database", "bad\tname"))
        );
        assertThat(e.getMessage(), containsString("[database]"));
    }

    public void testRejectsUnknownSettings() {
        expectThrows(ValidationException.class, () -> validator.validateDatasource(Map.of("url", "http://localhost:8123", "query", "x")));
    }

    public void testDatasetIsATable() {
        Map<String, DataSourceSetting> stored = validator.validateDatasource(settings("http://localhost:8123"));
        assertEquals(Map.of(), validator.validateDataset(stored, "clickhouse://events", Map.of()));
        assertEquals(Map.of(), validator.validateDataset(stored, "clickhouse://other_db/events", null));
    }

    public void testDatasetRejectsOtherResourcesAndSettings() {
        Map<String, DataSourceSetting> stored = validator.validateDatasource(settings("http://localhost:8123"));
        ValidationException e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(stored, "s3://bucket/key.parquet", Map.of())
        );
        assertThat(e.getMessage(), containsString("invalid ClickHouse resource"));

        e = expectThrows(
            ValidationException.class,
            () -> validator.validateDataset(stored, "clickhouse://events", Map.of("format", "csv"))
        );
        assertThat(e.getMessage(), containsString("unknown settings [format]"));
    }

    public void testDatasetTimestampColumn() {
        Map<String, DataSourceSetting> stored = validator.validateDatasource(settings("http://localhost:8123"));
        assertEquals(
            Map.of("timestamp_column", "event_time"),
            validator.validateDataset(stored, "clickhouse://events", Map.of("timestamp_column", "event_time"))
        );
        for (Object bad : new Object[] { "", " ", "a\nb", 42 }) {
            expectThrows(
                ValidationException.class,
                () -> validator.validateDataset(stored, "clickhouse://events", Map.of("timestamp_column", bad))
            );
        }
    }
}
