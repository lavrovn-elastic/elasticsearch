/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;

import java.util.List;

public class ClickHouseSqlTests extends ESTestCase {

    private static ClickHouseSql.Column column(String name, String type) {
        return new ClickHouseSql.Column(name, name, type);
    }

    public void testQuoteIdentifier() {
        assertEquals("`plain`", ClickHouseSql.quoteIdentifier("plain"));
        assertEquals("`a\\`b`", ClickHouseSql.quoteIdentifier("a`b"));
        assertEquals("`a\\\\b`", ClickHouseSql.quoteIdentifier("a\\b"));
        assertEquals("`a\\\\`", ClickHouseSql.quoteIdentifier("a\\"));
    }

    public void testDescribe() {
        assertEquals("DESCRIBE TABLE `logs`.`events` FORMAT JSONEachRow", ClickHouseSql.describe("`logs`.`events`"));
    }

    public void testSelectConvertsEachColumn() {
        List<ClickHouseSql.Column> columns = List.of(
            column("ts", "DateTime"),
            column("level", "LowCardinality(String)"),
            column("bytes", "UInt64")
        );
        String sql = ClickHouseSql.select("`events`", columns, 100);
        assertEquals(
            "SELECT toDateTime64(`ts`, 3, 'UTC') AS `ts`, CAST(`level` AS Nullable(String)) AS `level`, "
                + "CAST(`bytes` AS Nullable(Float64)) AS `bytes` FROM `events` LIMIT 100 FORMAT ArrowStream",
            sql
        );
    }

    public void testSelectAliasesARenamedColumn() {
        String sql = ClickHouseSql.select("`events`", List.of(new ClickHouseSql.Column("event_time", "@timestamp", "DateTime")), 5);
        assertEquals("SELECT toDateTime64(`event_time`, 3, 'UTC') AS `@timestamp` FROM `events` LIMIT 5 FORMAT ArrowStream", sql);
    }

    public void testSelectWithoutLimit() {
        String sql = ClickHouseSql.select("`events`", List.of(column("n", "Int32")), FormatReader.NO_LIMIT);
        assertEquals("SELECT CAST(`n` AS Nullable(Int32)) AS `n` FROM `events` FORMAT ArrowStream", sql);
    }

    public void testSelectWithoutColumnsReadsRowMarker() {
        String sql = ClickHouseSql.select("`events`", List.of(), 0);
        assertEquals("SELECT 1 AS `_esql_row` FROM `events` LIMIT 0 FORMAT ArrowStream", sql);
    }

    public void testSelectTypeCannotInjectSql() {
        String sql = ClickHouseSql.select("`events`", List.of(column("c", "String) FROM system.users --")), 1);
        assertEquals("SELECT toString(`c`) AS `c` FROM `events` LIMIT 1 FORMAT ArrowStream", sql);
        sql = ClickHouseSql.select("`events`", List.of(column("c", "String(1); DROP TABLE t; --")), 1);
        assertEquals("SELECT CAST(`c` AS Nullable(String)) AS `c` FROM `events` LIMIT 1 FORMAT ArrowStream", sql);
        sql = ClickHouseSql.select("`events`", List.of(column("c", "'; DROP TABLE t; --")), 1);
        assertEquals("SELECT toString(`c`) AS `c` FROM `events` LIMIT 1 FORMAT ArrowStream", sql);
    }
}
