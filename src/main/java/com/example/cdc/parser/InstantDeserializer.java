package com.example.cdc.parser;

import com.google.gson.JsonDeserializationContext;
import com.google.gson.JsonDeserializer;
import com.google.gson.JsonElement;
import com.google.gson.JsonParseException;

import java.lang.reflect.Type;
import java.time.Instant;

/**
 * Custom Gson deserializer for Instant type.
 */
public class InstantDeserializer implements JsonDeserializer<Instant> {

    @Override
    public Instant deserialize(JsonElement json, Type typeOfT,
                               JsonDeserializationContext context) throws JsonParseException {
        if (json == null || json.isJsonNull()) {
            return null;
        }

        String value = json.getAsString();
        if (value == null || value.isEmpty()) {
            return null;
        }

        try {
            // Parse ISO 8601 format
            return Instant.parse(value);
        } catch (Exception e) {
            throw new JsonParseException("Failed to parse Instant: " + value, e);
        }
    }
}