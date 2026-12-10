/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.common.Strings;
import org.elasticsearch.common.ValidationException;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceConfigDefinition;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceConfiguration;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public final class ClickHouseDataSourceConfiguration extends DataSourceConfiguration {

    static final DataSourceConfigDefinition URL = DataSourceConfigDefinition.plaintext("url");
    static final DataSourceConfigDefinition USERNAME = DataSourceConfigDefinition.plaintext("username");
    static final DataSourceConfigDefinition PASSWORD = DataSourceConfigDefinition.secret("password");
    static final DataSourceConfigDefinition DATABASE = DataSourceConfigDefinition.plaintext("database");

    private static final Map<String, DataSourceConfigDefinition> FIELDS = DataSourceConfigDefinition.mapOf(
        URL,
        USERNAME,
        PASSWORD,
        DATABASE
    );

    private ClickHouseDataSourceConfiguration(Map<String, Object> raw, Set<String> preexistingSecretKeys) {
        super(raw, FIELDS, preexistingSecretKeys);
    }

    public static ClickHouseDataSourceConfiguration fromMap(Map<String, Object> raw) {
        return fromMap(raw, Set.of());
    }

    public static ClickHouseDataSourceConfiguration fromMap(Map<String, Object> raw, Set<String> preexistingSecretKeys) {
        return new ClickHouseDataSourceConfiguration(raw == null ? Map.of() : raw, preexistingSecretKeys);
    }

    public static Set<String> secretFieldNames() {
        return secretFieldNamesFrom(FIELDS);
    }

    @Override
    protected void validate(ValidationException errors) {
        String url = get(URL.name());
        if (Strings.hasText(url) == false) {
            errors.addValidationError("[url] is required for a ClickHouse data source");
        } else {
            validateUrl(url, errors);
        }
        String username = get(USERNAME.name());
        if (username != null && username.isBlank()) {
            errors.addValidationError("[username] must not be blank; omit it to use the [default] user");
        }
        String database = get(DATABASE.name());
        if (database != null) {
            try {
                ClickHouseTable.checkName(database, "database");
            } catch (IllegalArgumentException e) {
                errors.addValidationError("[database] " + e.getMessage());
            }
        }
    }

    private static void validateUrl(String url, ValidationException errors) {
        URI uri;
        try {
            uri = new URI(url);
        } catch (URISyntaxException e) {
            errors.addValidationError("[url] is not a valid URL: " + e.getMessage());
            return;
        }
        String scheme = uri.getScheme() == null ? null : uri.getScheme().toLowerCase(Locale.ROOT);
        if ("http".equals(scheme) == false && "https".equals(scheme) == false) {
            errors.addValidationError("[url] must use http or https, the ClickHouse HTTP interface");
        }
        if (Strings.hasText(uri.getHost()) == false) {
            errors.addValidationError("[url] must name a host");
        }
        if (uri.getRawUserInfo() != null) {
            errors.addValidationError("[url] must not contain credentials; set [username] and [password] instead");
        }
        if (uri.getRawQuery() != null || uri.getRawFragment() != null) {
            errors.addValidationError("[url] must not have a query string or fragment");
        }
    }
}
