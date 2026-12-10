/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.common.ValidationException;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

final class ClickHouseDataSourceValidator implements DataSourceValidator {

    @Override
    public String type() {
        return ClickHouseTable.SCHEME;
    }

    @Override
    public Map<String, DataSourceSetting> validateDatasource(Map<String, Object> datasourceSettings) {
        return ClickHouseDataSourceConfiguration.fromMap(datasourceSettings).toStoredSettings();
    }

    @Override
    public Map<String, DataSourceSetting> validateDatasource(Map<String, Object> datasourceSettings, Set<String> existingSecretKeys) {
        return ClickHouseDataSourceConfiguration.fromMap(datasourceSettings, existingSecretKeys).toStoredSettings();
    }

    @Override
    public Map<String, Object> validateDataset(
        Map<String, DataSourceSetting> datasourceSettings,
        String resource,
        Map<String, Object> datasetSettings
    ) {
        ValidationException errors = new ValidationException();
        try {
            ClickHouseTable.parse(resource);
        } catch (IllegalArgumentException e) {
            errors.addValidationError(e.getMessage());
        }
        Map<String, Object> settings = datasetSettings == null ? Map.of() : datasetSettings;
        Set<String> unknown = new TreeSet<>(settings.keySet());
        unknown.remove(ClickHouseDatasetSettings.TIMESTAMP_COLUMN);
        if (unknown.isEmpty() == false) {
            errors.addValidationError(
                "unknown settings " + unknown + "; a ClickHouse dataset takes only [" + ClickHouseDatasetSettings.TIMESTAMP_COLUMN + "]"
            );
        }
        Object timestampColumn = settings.get(ClickHouseDatasetSettings.TIMESTAMP_COLUMN);
        if (timestampColumn != null) {
            if (timestampColumn instanceof String column) {
                try {
                    ClickHouseDatasetSettings.checkTimestampColumn(column);
                } catch (IllegalArgumentException e) {
                    errors.addValidationError(e.getMessage());
                }
            } else {
                errors.addValidationError("[" + ClickHouseDatasetSettings.TIMESTAMP_COLUMN + "] must be a string");
            }
        }
        errors.throwIfValidationErrorsExist();
        return timestampColumn == null ? Map.of() : Map.of(ClickHouseDatasetSettings.TIMESTAMP_COLUMN, timestampColumn);
    }
}
