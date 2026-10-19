//! The `high_water` tables in the module's store.

use cortexkit_store::Migration;

/// The migration namespace. A namespace of its own, like the runner's tag ledger, so a
/// binary that predates these tables still opens the store: cortexkit-store ignores a
/// namespace a binary does not know, but refuses one it knows recorded above its chain.
pub const NAMESPACE: &str = "high_water";

pub const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "
        -- One row per family: how many numbers the family has handed out in this store,
        -- across all of its sessions. Only ever raised, in the same transaction as the
        -- allocation it counts, so a store that lost allocations has a lower clock than
        -- the sidecar recorded.
        CREATE TABLE high_water_clock (
            family  TEXT PRIMARY KEY,
            value   INTEGER NOT NULL
        );
        -- Written by the first open that creates a sidecar. Its presence tells a first
        -- run after the upgrade apart from a store that has lived with a sidecar and is
        -- now opened without one. The generation is raised on every open, so a store
        -- from an earlier run carries a lower one than the sidecar.
        CREATE TABLE high_water_marker (
            id             INTEGER PRIMARY KEY CHECK (id = 0),
            store_uuid     TEXT NOT NULL,
            created_at_ms  INTEGER NOT NULL,
            generation     INTEGER NOT NULL
        );
        -- The value a family's counter starts from for a session this store has no row
        -- for yet. Raised by a scrub: a session created after the backup point exists
        -- outside the store but not inside it.
        CREATE TABLE high_water_floor (
            family  TEXT PRIMARY KEY,
            floor   INTEGER NOT NULL
        );
        -- One row per scrub: the durable record of what was repaired and why.
        CREATE TABLE high_water_scrub (
            generation  INTEGER PRIMARY KEY,
            at_ms       INTEGER NOT NULL,
            reason      TEXT NOT NULL,
            detail      TEXT NOT NULL
        );
        -- Subjects a scrub repaired in the store whose owner still has to repair them
        -- outside it, such as a session that must continue under a new lineage. Written
        -- in the scrub's transaction and removed only once the owner has done its part,
        -- so a crash in between leaves the work listed for the next open.
        CREATE TABLE high_water_affected (
            owner       TEXT NOT NULL,
            subject     TEXT NOT NULL,
            generation  INTEGER NOT NULL,
            PRIMARY KEY (owner, subject)
        );
    ",
}];
