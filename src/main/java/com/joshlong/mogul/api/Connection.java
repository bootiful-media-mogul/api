package com.joshlong.mogul.api;

import org.jspecify.annotations.Nullable;

import java.util.List;

/**
 * one page of a list, as graphql's cursor connections have it: the rows, each with the
 * cursor that the page after it starts from, and whether there is such a page. a
 * {@code totalCount} is only there when it was asked for. see {@link NewestFirst}, which
 * makes these.
 * <p>
 * it's a {@code *Connection} by name, so spring graphql's connection support hands it
 * through as it is, and its types are declared in the schema rather than generated, so
 * that they can carry the count.
 */
public record Connection<T>(List<Edge<T>> edges, PageInfo pageInfo, @Nullable Integer totalCount) {

	public record Edge<T>(T node, String cursor) {
	}

	public record PageInfo(boolean hasNextPage, boolean hasPreviousPage, @Nullable String startCursor,
			@Nullable String endCursor) {
	}

}
