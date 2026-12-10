/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.StorageEntry;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

import java.io.IOException;
import java.util.List;
import java.util.Set;

public class ClickHouseStorageProviderTests extends ESTestCase {

    public void testReportsMetadataWithoutIo() throws IOException {
        ClickHouseStorageProvider provider = new ClickHouseStorageProvider();
        StoragePath path = StoragePath.of("clickhouse://logs/service_logs");

        StorageEntry entry = provider.objectMetadata(path);

        assertEquals(path, entry.path());
        assertEquals(0L, entry.length());
        assertTrue(provider.exists(path));
        assertFalse(provider.supportsStableMetadata());
        assertEquals(List.of("clickhouse"), provider.supportedSchemes());
    }

    public void testIsNotReadAsBytes() {
        StorageObject object = new ClickHouseStorageProvider().newObject(StoragePath.of("clickhouse://service_logs"));

        expectThrows(IOException.class, object::newStream);
    }

    public void testRejectsOtherSchemes() {
        expectThrows(
            IllegalArgumentException.class,
            () -> new ClickHouseStorageProvider().newObject(StoragePath.of("s3://bucket/service_logs"))
        );
    }

    public void testPluginRegistersStorageForTheConnectorScheme() {
        ClickHouseDataSourcePlugin plugin = new ClickHouseDataSourcePlugin();

        assertEquals(Set.of("clickhouse"), plugin.supportedSchemes());
        assertEquals(plugin.supportedConnectorSchemes(), plugin.supportedSchemes());
        assertTrue(plugin.storageProviders(Settings.EMPTY).containsKey("clickhouse"));
        assertTrue(plugin.storageProviders(Settings.EMPTY).get("clickhouse").create(Settings.EMPTY) instanceof ClickHouseStorageProvider);
    }
}
