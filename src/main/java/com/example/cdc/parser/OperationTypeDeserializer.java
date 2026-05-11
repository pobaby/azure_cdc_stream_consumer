package com.example.cdc.parser;

import com.google.gson.JsonDeserializationContext;
import com.google.gson.JsonDeserializer;
import com.google.gson.JsonElement;
import com.google.gson.JsonParseException;

import java.lang.reflect.Type;

/**
 * Custom Gson deserializer for OperationType enum.
 */
public class OperationTypeDeserializer implements JsonDeserializer<OperationType> {

    @Override
    public OperationType deserialize(JsonElement json, Type typeOfT,
                                      JsonDeserializationContext context) throws JsonParseException {
        if (json == null || json.isJsonNull()) {
            return null;
        }

        String value = json.getAsString();
        if (value == null || value.isEmpty()) {
            return null;
        }

        try {
            return OperationType.fromCesValue(value);
        } catch (IllegalArgumentException e) {
            throw new JsonParseException("Unknown operation type: " + value, e);
        }
    }
}