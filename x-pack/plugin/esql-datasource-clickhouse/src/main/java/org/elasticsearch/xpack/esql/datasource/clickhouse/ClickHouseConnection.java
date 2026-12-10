/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

record ClickHouseConnection(URI url, String username, @Nullable String password, @Nullable String database) {

    static final String DEFAULT_USER = "default";

    static ClickHouseConnection fromConfig(Map<String, Object> config) {
        Map<String, Object> settings = datasourceSettings(config);
        String url = Objects.toString(settings.get(ClickHouseDataSourceConfiguration.URL.name()), null);
        if (Strings.hasText(url) == false) {
            throw new IllegalArgumentException(
                "a ClickHouse dataset needs a [clickhouse] data source with a [url]; it cannot be read without one"
            );
        }
        String username = Objects.toString(settings.get(ClickHouseDataSourceConfiguration.USERNAME.name()), null);
        String password = Objects.toString(settings.get(ClickHouseDataSourceConfiguration.PASSWORD.name()), null);
        String database = Objects.toString(settings.get(ClickHouseDataSourceConfiguration.DATABASE.name()), null);
        return new ClickHouseConnection(
            URI.create(url),
            Strings.hasText(username) ? username : DEFAULT_USER,
            password,
            Strings.hasText(database) ? database : null
        );
    }

    private static Map<String, Object> datasourceSettings(Map<String, Object> config) {
        if (config == null) {
            return Map.of();
        }
        if (config.get(ExternalSourceResolver.DATASOURCE_CONFIG_KEY) instanceof Map<?, ?> nested) {
            Map<String, Object> settings = new HashMap<>(nested.size());
            nested.forEach((key, value) -> settings.put(String.valueOf(key), value));
            return settings;
        }
        return config;
    }

    @Override
    public String toString() {
        return "ClickHouseConnection[url=" + url + ", username=" + username + ", database=" + database + "]";
    }
}
