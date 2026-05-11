package com.example.cdc.parser;

import lombok.Data;

/**
 * Primary key information from CES CloudEvents.
 */
@Data
public class PrimaryKeyInfo {

    /**
     * Primary key column name.
     */
    private String columnname;

    /**
     * Primary key value (as string).
     */
    private String value;
}