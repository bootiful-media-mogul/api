package com.joshlong.mogul.api.publications;

import com.joshlong.mogul.api.Publication;
import com.joshlong.mogul.api.PublisherPlugin;
import org.junit.jupiter.api.Test;

import java.util.Date;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * outcomes recorded before the content column existed get their content back from the
 * publication's context -- but only the text they previewed, never anything else in
 * there.
 */
class PublicationOutcomeContentTest {

	private static final String POST = "the first line\n\nand a second paragraph, "
			+ "long enough to be cut ".repeat(10);

	private static Publication.Outcome legacy(String key, String preview) {
		return new Publication.Outcome(1, new Date(), true, null, key, null, preview, null);
	}

	@Test
	void legacyOutcomesRecoverTheirContentFromTheContext() {
		var outcome = legacy("linkedin", PublisherPlugin.PublishContext.preview(POST));
		var withContent = PublicationRowMapper.withContent(outcome, Map.of("linkedin", POST));
		assertEquals(POST, withContent.content());
	}

	@Test
	void outcomesThatAlreadyHaveContentKeepIt() {
		var outcome = new Publication.Outcome(1, new Date(), true, null, "linkedin", null, "p", "the stored content");
		var withContent = PublicationRowMapper.withContent(outcome, Map.of("linkedin", "something else"));
		assertEquals("the stored content", withContent.content());
	}

	@Test
	void outcomesWithoutAPreviewNeverReadTheContext() {
		// a plugin named for its settings key must not have its secret handed back as
		// content
		var outcome = legacy("apiKey", null);
		assertNull(PublicationRowMapper.withContent(outcome, Map.of("apiKey", "s3cr3t")).content());
	}

	@Test
	void contextTextThatDoesNotMatchThePreviewIsIgnored() {
		var outcome = legacy("x", "the tweet that went out");
		assertNull(PublicationRowMapper.withContent(outcome, Map.of("x", "an api secret")).content());
		assertNull(PublicationRowMapper.withContent(outcome, Map.of()).content());
		assertNull(PublicationRowMapper.withContent(outcome, null).content());
	}

}
