-- An event can be larger than 4000 characters, such as a quiz result with hundreds of winners.
-- PostgreSQL can't index values that large in a B-tree, so the index no longer covers the event.
DROP INDEX ix_event_publication_listener_id_serialized_event;
ALTER TABLE event_publication ALTER COLUMN serialized_event SET DATA TYPE TEXT;
CREATE INDEX ix_event_publication_listener_id ON event_publication (listener_id);
