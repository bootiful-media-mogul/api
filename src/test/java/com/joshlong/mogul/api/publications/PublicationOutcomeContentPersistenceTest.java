package com.joshlong.mogul.api.publications;

import com.joshlong.mogul.api.Publication;
import com.joshlong.mogul.api.PublisherPlugin;
import com.joshlong.mogul.api.podcasts.Episode;
import com.joshlong.mogul.utils.JsonUtils;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.security.crypto.encrypt.TextEncryptor;

import java.util.Date;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

/**
 * the whole text of an ayrshare post comes back with its outcome: from the content column
 * for the outcomes written since it existed, and from the publication's context for the
 * ones written before.
 */
@SpringBootTest
class PublicationOutcomeContentPersistenceTest {

	private static final String LINKEDIN = "a linkedin post\n\nwith paragraphs, " + "and more words ".repeat(20);

	private static final String X = "a tweet that goes on " + "and on ".repeat(30);

	@Test
	void theWholePostComesBack(@Autowired JdbcClient db, @Autowired PublicationService publicationService,
			@Autowired TextEncryptor textEncryptor) {
		var mogulId = db.sql("select id from mogul").query((rs, _) -> rs.getLong("id")).list().getFirst();
		var context = Map.of("linkedin", LINKEDIN, "x", X, "apiKey", "s3cr3t");
		var publicationId = db.sql("""
				insert into publication(state, mogul_id, plugin, created, published, context, payload, payload_class)
				values (?,?,?,?,?,?,?,?) returning id
				""")
			.params(Publication.State.PUBLISHED.name(), mogulId, "test-ayrshare", new Date(), new Date(),
					textEncryptor.encrypt(JsonUtils.write(context)), "1", Episode.class.getName())
			.query((rs, _) -> rs.getLong("id"))
			.single();
		try {
			var insert = "insert into publication_outcome(publication_id, success, key, preview, content) values (?,?,?,?,?)";
			// written since the content column: the content is stored
			db.sql(insert)
				.params(publicationId, true, "linkedin", PublisherPlugin.PublishContext.preview(LINKEDIN), LINKEDIN)
				.update();
			// written before it: only the preview was stored
			db.sql(insert).params(publicationId, true, "x", PublisherPlugin.PublishContext.preview(X), null).update();
			// an outcome with nothing to preview, keyed like a secret in the context
			db.sql(insert).params(publicationId, true, "apiKey", null, null).update();

			var publication = publicationService.getPublicationsByIds(Set.of(publicationId)).get(publicationId);
			var outcomes = publication.outcomes();
			assertEquals(3, outcomes.size());
			for (var outcome : outcomes) {
				switch (outcome.key()) {
					case "linkedin" -> assertEquals(LINKEDIN, outcome.content());
					case "x" -> assertEquals(X, outcome.content());
					default -> assertNull(outcome.content(), "nothing from the context but the post itself");
				}
			}
		} //
		finally {
			db.sql("delete from publication_outcome where publication_id = ?").params(publicationId).update();
			db.sql("delete from publication where id = ?").params(publicationId).update();
		}
	}

}
