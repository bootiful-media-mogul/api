package com.joshlong.mogul.api;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.List;

class NewestFirstTest {

	private record Row(long id, Date created) {
	}

	@Test
	void noFirstIsTheDefaultPage() {
		var page = NewestFirst.of(null, null);
		Assertions.assertEquals(NewestFirst.DEFAULT_FIRST, page.first());
		Assertions.assertEquals(" order by c desc, i desc limit ? ", page.sql("c", "i"));
		Assertions.assertEquals(List.of(NewestFirst.DEFAULT_FIRST + 1), page.params());
	}

	@Test
	void aCursorPicksUpAfterItsRow() {
		var created = Timestamp.from(Instant.parse("2026-11-01T10:15:30.123456Z"));
		var page = NewestFirst.of(10, NewestFirst.cursor(created, 42));
		Assertions.assertEquals(" and (c, i) < (?, ?)  order by c desc, i desc limit ? ", page.sql("c", "i"));
		Assertions.assertEquals(
				List.of(OffsetDateTime.of(2026, 11, 1, 10, 15, 30, 123_456_000, ZoneOffset.UTC), 42L, 11),
				page.params(), "the cursor keeps the microseconds that postgres does");
	}

	@Test
	void anEmptyCursorIsTheFirstPage() {
		Assertions.assertNull(NewestFirst.of(5, "").afterId());
	}

	@Test
	void tooManyOrTooFewRowsAreRefused() {
		Assertions.assertThrows(IllegalArgumentException.class, () -> NewestFirst.of(NewestFirst.MAX_FIRST + 1, null));
		Assertions.assertThrows(IllegalArgumentException.class, () -> NewestFirst.of(-1, null));
		Assertions.assertEquals(0, NewestFirst.of(0, null).first(), "no rows, for just the count");
	}

	@Test
	void aBadCursorIsRefused() {
		for (var cursor : List.of("not base64!", "bm9zbGFzaA", "bm90LWEtZGF0ZS8x"))
			Assertions.assertThrows(IllegalArgumentException.class, () -> NewestFirst.of(5, cursor), cursor);
	}

	@Test
	void theExtraRowMeansThereIsAnotherPage() {
		var page = NewestFirst.of(2, null);
		var rows = List.of(new Row(3, new Date(3000)), new Row(2, new Date(2000)), new Row(1, new Date(1000)));
		var connection = page.connection(rows, Row::created, Row::id, 3);
		Assertions.assertEquals(List.of(3L, 2L), connection.edges().stream().map(e -> e.node().id()).toList());
		Assertions.assertTrue(connection.pageInfo().hasNextPage());
		Assertions.assertFalse(connection.pageInfo().hasPreviousPage());
		Assertions.assertEquals(connection.edges().getLast().cursor(), connection.pageInfo().endCursor());
		Assertions.assertEquals(3, connection.totalCount());
		var next = NewestFirst.of(2, connection.pageInfo().endCursor());
		Assertions.assertEquals(2L, next.afterId());
		Assertions.assertEquals(Instant.ofEpochMilli(2000), next.afterCreated());
	}

	@Test
	void theLastPageHasNoNext() {
		var page = NewestFirst.of(2, NewestFirst.cursor(new Date(5000), 5));
		var connection = page.connection(List.of(new Row(1, new Date(1000))), Row::created, Row::id, null);
		Assertions.assertFalse(connection.pageInfo().hasNextPage());
		Assertions.assertTrue(connection.pageInfo().hasPreviousPage());
		Assertions.assertNull(connection.totalCount());
	}

	@Test
	void anEmptyPageHasNoCursors() {
		var connection = NewestFirst.of(2, null).connection(List.<Row>of(), Row::created, Row::id, 0);
		Assertions.assertTrue(connection.edges().isEmpty());
		Assertions.assertFalse(connection.pageInfo().hasNextPage());
		Assertions.assertNull(connection.pageInfo().startCursor());
		Assertions.assertNull(connection.pageInfo().endCursor());
	}

}
