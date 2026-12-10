/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.test.ESTestCase;

public class ClickHouseTableTests extends ESTestCase {

    public void testParseTableOnly() {
        ClickHouseTable table = ClickHouseTable.parse("clickhouse://events");
        assertNull(table.database());
        assertEquals("events", table.table());
    }

    public void testParseDatabaseAndTable() {
        ClickHouseTable table = ClickHouseTable.parse("clickhouse://logs/events");
        assertEquals("logs", table.database());
        assertEquals("events", table.table());
    }

    public void testSchemeIsCaseInsensitive() {
        assertTrue(ClickHouseTable.isClickHouseLocation("ClickHouse://events"));
        assertEquals("events", ClickHouseTable.parse("CLICKHOUSE://events").table());
    }

    public void testOtherLocationsAreNotClickHouse() {
        assertFalse(ClickHouseTable.isClickHouseLocation(null));
        assertFalse(ClickHouseTable.isClickHouseLocation("s3://bucket/key.parquet"));
        assertFalse(ClickHouseTable.isClickHouseLocation("clickhouse:events"));
    }

    public void testRejectsBadLocations() {
        for (String location : new String[] {
            "s3://bucket/key",
            "clickhouse://",
            "clickhouse://db/",
            "clickhouse:///events",
            "clickhouse://a/b/c",
            "clickhouse://bad\nname" }) {
            expectThrows(IllegalArgumentException.class, () -> ClickHouseTable.parse(location));
        }
    }

    public void testQualifiedName() {
        assertEquals("`events`", ClickHouseTable.parse("clickhouse://events").qualifiedName(null));
        assertEquals("`logs`.`events`", ClickHouseTable.parse("clickhouse://events").qualifiedName("logs"));
        assertEquals("`own`.`events`", ClickHouseTable.parse("clickhouse://own/events").qualifiedName("logs"));
    }

    public void testQualifiedNameQuotesHostileNames() {
        String qualified = ClickHouseTable.parse("clickhouse://x`; DROP TABLE t; --").qualifiedName(null);
        assertEquals("`x\\`; DROP TABLE t; --`", qualified);
    }
}
