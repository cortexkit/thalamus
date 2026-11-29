-- Version 1 of thalamus_high_water, generated from a store started by d298bf681.
CREATE TABLE IF NOT EXISTS high_water_clock (
            family  TEXT PRIMARY KEY,
            value   INTEGER NOT NULL
        );
CREATE TABLE IF NOT EXISTS high_water_marker (
            id             INTEGER PRIMARY KEY CHECK (id = 0),
            store_uuid     TEXT NOT NULL,
            created_at_ms  INTEGER NOT NULL,
            generation     INTEGER NOT NULL
        );
CREATE TABLE IF NOT EXISTS high_water_floor (
            family  TEXT PRIMARY KEY,
            floor   INTEGER NOT NULL
        );
CREATE TABLE IF NOT EXISTS high_water_scrub (
            generation  INTEGER PRIMARY KEY,
            at_ms       INTEGER NOT NULL,
            reason      TEXT NOT NULL,
            detail      TEXT NOT NULL
        );
CREATE TABLE IF NOT EXISTS high_water_affected (
            owner       TEXT NOT NULL,
            subject     TEXT NOT NULL,
            generation  INTEGER NOT NULL,
            PRIMARY KEY (owner, subject)
        );
