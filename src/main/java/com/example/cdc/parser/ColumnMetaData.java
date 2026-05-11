package com.example.cdc.parser;

import lombok.AllArgsConstructor;
import lombok.Data;

/**
 * Column metadata for change event.
 */
@Data
@AllArgsConstructor
public class ColumnMetaData {

    /**
     * Column name.
     */
    private String name;

    /**
     * Column type.
     */
    private String type;

    /**
     * Column index.
     */
    private int index;
}