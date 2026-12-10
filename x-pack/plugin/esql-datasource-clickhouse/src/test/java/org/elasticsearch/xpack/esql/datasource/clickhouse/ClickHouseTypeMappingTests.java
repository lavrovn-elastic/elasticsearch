/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.clickhouse.ClickHouseTypeMapping.Conversion;

public class ClickHouseTypeMappingTests extends ESTestCase {

    private static void assertMapping(String clickHouseType, DataType dataType, Conversion conversion) {
        ClickHouseTypeMapping.ColumnMapping mapping = ClickHouseTypeMapping.forType(clickHouseType);
        assertEquals(clickHouseType, dataType, mapping.dataType());
        assertEquals(clickHouseType, conversion, mapping.conversion());
    }

    public void testIntegers() {
        for (String type : new String[] { "Int8", "Int16", "Int32", "UInt8", "UInt16" }) {
            assertMapping(type, DataType.INTEGER, Conversion.INT32);
        }
        assertMapping("Int64", DataType.LONG, Conversion.INT64);
        assertMapping("UInt32", DataType.LONG, Conversion.INT64);
        assertMapping("UInt64", DataType.DOUBLE, Conversion.FLOAT64);
        assertMapping("Int128", DataType.KEYWORD, Conversion.TEXT);
    }

    public void testFloatsAndDecimals() {
        assertMapping("Float32", DataType.DOUBLE, Conversion.FLOAT64);
        assertMapping("Float64", DataType.DOUBLE, Conversion.FLOAT64);
        assertMapping("Decimal(18, 4)", DataType.DOUBLE, Conversion.FLOAT64);
        assertMapping("Decimal128(6)", DataType.DOUBLE, Conversion.FLOAT64);
    }

    public void testBooleanAndString() {
        assertMapping("Bool", DataType.BOOLEAN, Conversion.BOOL);
        assertMapping("String", DataType.KEYWORD, Conversion.STRING);
        assertMapping("FixedString(16)", DataType.KEYWORD, Conversion.TEXT);
    }

    public void testDates() {
        assertMapping("Date", DataType.DATETIME, Conversion.MILLIS);
        assertMapping("Date32", DataType.DATETIME, Conversion.MILLIS);
        assertMapping("DateTime", DataType.DATETIME, Conversion.MILLIS);
        assertMapping("DateTime('Europe/Berlin')", DataType.DATETIME, Conversion.MILLIS);
        assertMapping("DateTime64(3)", DataType.DATETIME, Conversion.MILLIS);
        assertMapping("DateTime64(0, 'UTC')", DataType.DATETIME, Conversion.MILLIS);
        assertMapping("DateTime64(6, 'UTC')", DataType.DATE_NANOS, Conversion.NANOS);
        assertMapping("DateTime64(9)", DataType.DATE_NANOS, Conversion.NANOS);
    }

    public void testWrappersAreUnwrapped() {
        assertMapping("Nullable(Int32)", DataType.INTEGER, Conversion.INT32);
        assertMapping("LowCardinality(String)", DataType.KEYWORD, Conversion.STRING);
        assertMapping("LowCardinality(Nullable(String))", DataType.KEYWORD, Conversion.STRING);
        assertMapping("Nullable(DateTime64(6))", DataType.DATE_NANOS, Conversion.NANOS);
    }

    public void testOtherTypesAreText() {
        for (String type : new String[] { "UUID", "IPv4", "IPv6", "Enum8('a' = 1)", "Array(String)", "Map(String, UInt64)", "JSON" }) {
            assertMapping(type, DataType.KEYWORD, Conversion.TEXT);
        }
        assertMapping("Nothing", DataType.KEYWORD, Conversion.NULL);
    }

    public void testExpressions() {
        assertEquals("CAST(`c` AS Nullable(Int32))", ClickHouseTypeMapping.forType("UInt16").expression("`c`"));
        assertEquals("toDateTime64(`c`, 9, 'UTC')", ClickHouseTypeMapping.forType("DateTime64(6)").expression("`c`"));
        assertEquals("toString(`c`)", ClickHouseTypeMapping.forType("UUID").expression("`c`"));
        assertEquals("CAST(NULL AS Nullable(String))", ClickHouseTypeMapping.forType("Nothing").expression("`c`"));
    }
}
