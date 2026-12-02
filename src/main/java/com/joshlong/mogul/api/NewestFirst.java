package com.joshlong.mogul.api;

import org.jspecify.annotations.Nullable;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.List;
import java.util.function.Function;

/**
 * a page of a list, newest first: the {@code first} rows older than the row the
 * {@code after} cursor names, or the newest {@code first} rows without one.
 * <p>
 * this is keyset paging. a cursor is the {@code (created, id)} of the last row a client
 * has, so the next page is a walk down an index on {@code (owner, created desc, id desc)}
 * from there, however deep it is, rather than an {@code offset} that sorts and skips
 * every row before it. rows created or deleted between pages don't shift the pages that
 * follow, and the cursor is the whole of the state, so any replica can serve any page.
 * <p>
 * one more row than the page is asked for, and that row, never returned, is how
 * {@link #connection} knows there's another page.
 */
public record NewestFirst(int first, @Nullable Instant afterCreated, @Nullable Long afterId) {

	/** the page size when none is asked for */
	public static final int DEFAULT_FIRST = 50;

	/** the most rows a page may have, so that no one asks for everything */
	public static final int MAX_FIRST = 100;

	public NewestFirst {
		Assert.isTrue(first >= 0 && first <= MAX_FIRST, "first must be between 0 and " + MAX_FIRST);
		Assert.isTrue((afterCreated == null) == (afterId == null), "a cursor has both a time and an id");
	}

	/** a page, from the graphql arguments: no {@code first} is the default page */
	public static NewestFirst of(@Nullable Integer first, @Nullable String after) {
		var size = first == null ? DEFAULT_FIRST : first;
		if (!StringUtils.hasText(after))
			return new NewestFirst(size, null, null);
		var decoded = decode(after);
		var split = decoded.lastIndexOf('/');
		Assert.isTrue(split > 0, "the cursor [" + after + "] is not valid");
		try {
			return new NewestFirst(size, Instant.parse(decoded.substring(0, split)),
					Long.parseLong(decoded.substring(split + 1)));
		} //
		catch (RuntimeException e) {
			throw new IllegalArgumentException("the cursor [" + after + "] is not valid", e);
		}
	}

	/** the cursor that a page after {@code (created, id)} starts from */
	public static String cursor(Date created, long id) {
		// Timestamp, which is what the row mappers read, keeps the microseconds in
		// toInstant(); a cursor rounded to the millisecond would skip, or repeat, rows
		// created within the same millisecond
		var value = created.toInstant() + "/" + id;
		return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
	}

	private static String decode(String cursor) {
		try {
			return new String(Base64.getUrlDecoder().decode(cursor), StandardCharsets.UTF_8);
		} //
		catch (IllegalArgumentException e) {
			throw new IllegalArgumentException("the cursor [" + cursor + "] is not valid", e);
		}
	}

	/**
	 * the sql that goes after a query's {@code where} clause: the rows after the cursor,
	 * if there is one, in order, and one more than a page of them. its placeholders take
	 * {@link #params()}.
	 * @param created the column of when a row was created
	 * @param id the column of the row's id
	 */
	public String sql(String created, String id) {
		var after = this.afterId == null ? "" : " and (" + created + ", " + id + ") < (?, ?) ";
		return after + " order by " + created + " desc, " + id + " desc limit ? ";
	}

	/** the values for the placeholders in {@link #sql}, in the same order */
	public List<Object> params() {
		var params = new ArrayList<>();
		if (this.afterId != null) {
			params.add(OffsetDateTime.ofInstant(this.afterCreated, ZoneOffset.UTC));
			params.add(this.afterId);
		}
		params.add(this.first + 1);
		return params;
	}

	/**
	 * the page, from the rows that {@link #sql} found
	 * @param rows the rows, in the order {@link #sql} gave them, with the one extra
	 * @param totalCount how many rows there are in all, or {@code null} if no one asked
	 */
	public <T> Connection<T> connection(List<T> rows, Function<T, Date> created, Function<T, Long> id,
			@Nullable Integer totalCount) {
		var edges = rows.stream()
			.limit(this.first)
			.map(row -> new Connection.Edge<>(row, cursor(created.apply(row), id.apply(row))))
			.toList();
		var pageInfo = new Connection.PageInfo(rows.size() > this.first, this.afterId != null,
				edges.isEmpty() ? null : edges.getFirst().cursor(), edges.isEmpty() ? null : edges.getLast().cursor());
		return new Connection<>(edges, pageInfo, totalCount);
	}

}
