package io.github.ykisana.olly.room;

/**
 * A viewer whose room token was checked.
 *
 * @param version the room's version when it was checked, the first one that this viewer may see
 */
public record AuthenticatedViewer(Viewer viewer, long version) {}
