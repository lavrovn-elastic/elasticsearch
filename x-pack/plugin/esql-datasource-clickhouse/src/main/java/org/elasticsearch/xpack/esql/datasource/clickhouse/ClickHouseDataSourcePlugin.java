/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasources.spi.ConnectorFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.util.Map;
import java.util.Set;

public class ClickHouseDataSourcePlugin extends Plugin implements DataSourcePlugin {

    @Override
    public Set<String> supportedSchemes() {
        return Set.of(ClickHouseTable.SCHEME);
    }

    @Override
    public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
        return Map.of(ClickHouseTable.SCHEME, StorageProviderFactory.noConfigKeys(ClickHouseStorageProvider::new));
    }

    @Override
    public Set<String> supportedConnectorSchemes() {
        return Set.of(ClickHouseTable.SCHEME);
    }

    @Override
    public Map<String, ConnectorFactory> connectors(Settings settings) {
        return Map.of(ClickHouseTable.SCHEME, new ClickHouseConnectorFactory());
    }

    @Override
    public Map<String, DataSourceValidator> datasourceValidators(Settings settings) {
        DataSourceValidator validator = new ClickHouseDataSourceValidator();
        return Map.of(validator.type(), validator);
    }

    @Override
    public Set<String> datasourceSecretSettingNames() {
        return ClickHouseDataSourceConfiguration.secretFieldNames();
    }
}
