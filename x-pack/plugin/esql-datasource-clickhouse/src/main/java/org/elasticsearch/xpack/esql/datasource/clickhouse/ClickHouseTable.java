/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.core.Nullable;

record ClickHouseTable(@Nullable String database, String table) {

    static final String SCHEME = "clickhouse";
    static final String PREFIX = SCHEME + "://";

    ClickHouseTable {
        if (database != null) {
            checkName(database, "database");
        }
        checkName(table, "table");
    }

    static boolean isClickHouseLocation(@Nullable String location) {
        return location != null && location.regionMatches(true, 0, PREFIX, 0, PREFIX.length());
    }

    static ClickHouseTable parse(String location) {
        if (isClickHouseLocation(location) == false) {
            throw new IllegalArgumentException(invalidResource(location));
        }
        String[] parts = location.substring(PREFIX.length()).split("/", -1);
        return switch (parts.length) {
            case 1 -> new ClickHouseTable(null, parts[0]);
            case 2 -> new ClickHouseTable(parts[0], parts[1]);
            default -> throw new IllegalArgumentException(invalidResource(location));
        };
    }

    String qualifiedName(@Nullable String defaultDatabase) {
        String db = database != null ? database : defaultDatabase;
        String quotedTable = ClickHouseSql.quoteIdentifier(table);
        return db == null ? quotedTable : ClickHouseSql.quoteIdentifier(db) + "." + quotedTable;
    }

    static void checkName(String name, String kind) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("ClickHouse " + kind + " name must not be empty");
        }
        for (int i = 0; i < name.length(); i++) {
            if (Character.isISOControl(name.charAt(i))) {
                throw new IllegalArgumentException("ClickHouse " + kind + " name must not contain control characters");
            }
        }
    }

    private static String invalidResource(String location) {
        return "invalid ClickHouse resource [" + location + "]; expected [" + PREFIX + "table] or [" + PREFIX + "database/table]";
    }
}
