/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.clickhouse;

import org.elasticsearch.xpack.esql.core.type.DataType;

final class ClickHouseTypeMapping {

    private static final String NULLABLE = "Nullable(";
    private static final String LOW_CARDINALITY = "LowCardinality(";

    private ClickHouseTypeMapping() {}

    record ColumnMapping(DataType dataType, Conversion conversion) {

        String expression(String quotedColumn) {
            return switch (conversion) {
                case INT32 -> "CAST(" + quotedColumn + " AS Nullable(Int32))";
                case INT64 -> "CAST(" + quotedColumn + " AS Nullable(Int64))";
                case FLOAT64 -> "CAST(" + quotedColumn + " AS Nullable(Float64))";
                case BOOL -> "CAST(" + quotedColumn + " AS Nullable(Bool))";
                case STRING -> "CAST(" + quotedColumn + " AS Nullable(String))";
                case MILLIS -> "toDateTime64(" + quotedColumn + ", 3, 'UTC')";
                case NANOS -> "toDateTime64(" + quotedColumn + ", 9, 'UTC')";
                case TEXT -> "toString(" + quotedColumn + ")";
                case NULL -> "CAST(NULL AS Nullable(String))";
            };
        }
    }

    enum Conversion {
        INT32,
        INT64,
        FLOAT64,
        BOOL,
        STRING,
        MILLIS,
        NANOS,
        TEXT,
        NULL
    }

    static ColumnMapping forType(String clickHouseType) {
        String type = unwrap(clickHouseType.trim());
        int paren = type.indexOf('(');
        String name = paren < 0 ? type : type.substring(0, paren).trim();
        return switch (name) {
            case "Int8", "Int16", "Int32", "UInt8", "UInt16" -> new ColumnMapping(DataType.INTEGER, Conversion.INT32);
            case "Int64", "UInt32" -> new ColumnMapping(DataType.LONG, Conversion.INT64);
            case "UInt64", "Float32", "Float64", "Decimal", "Decimal32", "Decimal64", "Decimal128", "Decimal256" -> new ColumnMapping(
                DataType.DOUBLE,
                Conversion.FLOAT64
            );
            case "Bool", "Boolean" -> new ColumnMapping(DataType.BOOLEAN, Conversion.BOOL);
            case "String" -> new ColumnMapping(DataType.KEYWORD, Conversion.STRING);
            case "Date", "Date32", "DateTime", "DateTime32" -> new ColumnMapping(DataType.DATETIME, Conversion.MILLIS);
            case "DateTime64" -> dateTime64Precision(type) <= 3
                ? new ColumnMapping(DataType.DATETIME, Conversion.MILLIS)
                : new ColumnMapping(DataType.DATE_NANOS, Conversion.NANOS);
            case "Nothing" -> new ColumnMapping(DataType.KEYWORD, Conversion.NULL);
            default -> new ColumnMapping(DataType.KEYWORD, Conversion.TEXT);
        };
    }

    private static String unwrap(String type) {
        String current = type;
        while (current.endsWith(")")) {
            if (current.startsWith(NULLABLE)) {
                current = current.substring(NULLABLE.length(), current.length() - 1).trim();
            } else if (current.startsWith(LOW_CARDINALITY)) {
                current = current.substring(LOW_CARDINALITY.length(), current.length() - 1).trim();
            } else {
                break;
            }
        }
        return current;
    }

    private static int dateTime64Precision(String type) {
        int open = type.indexOf('(');
        if (open < 0) {
            return 3;
        }
        int end = open + 1;
        while (end < type.length() && Character.isDigit(type.charAt(end))) {
            end++;
        }
        String digits = type.substring(open + 1, end);
        if (digits.isEmpty()) {
            return 3;
        }
        return digits.length() > 2 ? 9 : Integer.parseInt(digits);
    }
}
