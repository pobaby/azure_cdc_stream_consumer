package com.example.cdc.parser;

import lombok.Data;

/**
 * Column metadata from CES CloudEvents.
 */
@Data
public class ColumnInfo {

    /**
     * Column name.
     */
    private String name;

    /**
     * Column type (e.g., int, varchar(100)).
     */
    private String type;

    /**
     * Column index position.
     */
    private int index;
}