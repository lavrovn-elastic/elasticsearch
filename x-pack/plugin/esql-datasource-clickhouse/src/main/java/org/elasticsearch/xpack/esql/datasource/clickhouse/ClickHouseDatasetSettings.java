/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;

import java.util.Map;
import java.util.Objects;

final class ClickHouseDatasetSettings {

    static final String TIMESTAMP_COLUMN = "timestamp_column";
    static final String TIMESTAMP_FIELD = "@timestamp";

    private ClickHouseDatasetSettings() {}

    @Nullable
    static String timestampColumn(@Nullable Map<String, Object> config) {
        if (config == null) {
            return null;
        }
        String column = Objects.toString(config.get(TIMESTAMP_COLUMN), null);
        return Strings.hasText(column) ? column : null;
    }

    static void checkTimestampColumn(String column) {
        if (Strings.hasText(column) == false) {
            throw new IllegalArgumentException("[" + TIMESTAMP_COLUMN + "] must not be empty");
        }
        for (int i = 0; i < column.length(); i++) {
            if (Character.isISOControl(column.charAt(i))) {
                throw new IllegalArgumentException("[" + TIMESTAMP_COLUMN + "] must not contain control characters");
            }
        }
    }
}
