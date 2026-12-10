/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.List;
import java.util.Locale;

final class ClickHouseStorageProvider implements StorageProvider {

    private record ClickHouseIdentity() implements StorageIdentity {}

    private static final ClickHouseIdentity IDENTITY = new ClickHouseIdentity();

    @Override
    public StorageObject newObject(StoragePath path) {
        return newObject(path, 0L, null);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return newObject(path, length, null);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        validateScheme(path);
        return new ClickHouseStorageObject(path, length, lastModified);
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
        throw new UnsupportedOperationException("ClickHouse tables cannot be listed; name one table per dataset");
    }

    @Override
    public StorageChildren listChildren(StoragePath prefix, int limit) {
        return null;
    }

    @Override
    public boolean exists(StoragePath path) {
        validateScheme(path);
        return true;
    }

    @Override
    public List<String> supportedSchemes() {
        return List.of(ClickHouseTable.SCHEME);
    }

    @Override
    public boolean supportsStableMetadata() {
        return false;
    }

    @Override
    public void close() {}

    private static void validateScheme(StoragePath path) {
        String scheme = path.scheme().toLowerCase(Locale.ROOT);
        if (ClickHouseTable.SCHEME.equals(scheme) == false) {
            throw new IllegalArgumentException("ClickHouse storage only handles clickhouse:// locations, got [" + scheme + "]");
        }
    }

    private record ClickHouseStorageObject(StoragePath path, long length, Instant lastModified) implements StorageObject {

        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

        @Override
        public InputStream newStream(long position, long length) throws IOException {
            throw new IOException("ClickHouse tables are read through the ClickHouse connector, not as byte streams");
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StorageIdentity storageIdentity() {
            return IDENTITY;
        }
    }
}
