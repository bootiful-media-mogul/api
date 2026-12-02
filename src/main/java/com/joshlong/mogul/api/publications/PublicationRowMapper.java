package com.joshlong.mogul.api.publications;

import com.joshlong.mogul.api.Publication;
import com.joshlong.mogul.api.PublisherPlugin;
import com.joshlong.mogul.utils.JdbcUtils;
import com.joshlong.mogul.utils.JsonUtils;
import com.joshlong.mogul.utils.ReflectionUtils;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.SqlArrayValue;
import org.springframework.security.crypto.encrypt.TextEncryptor;
import org.springframework.util.Assert;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

class PublicationRowMapper implements RowMapper<Publication> {

	// @formatter:off
	private final ParameterizedTypeReference<Map<String, String>> mapParameterizedTypeReference =
			new ParameterizedTypeReference<>() {};
	// @formatter:on

	private final Map<Long, List<Publication.Outcome>> publicationToOutcomes = new ConcurrentHashMap<>();

	private final Map<Long, Map<String, String>> publicationToContext = new ConcurrentHashMap<>();

	private final TextEncryptor textEncryptor;

	private final JdbcClient db;

	private final RowMapper<PublicationOutcome> outcomeRowMapper = (rs, _) -> {
		var outcome = new Publication.Outcome(rs.getInt("id"), //
				rs.getTimestamp("created"), //
				rs.getBoolean("success"), //
				JdbcUtils.url(rs, "uri"), //
				rs.getString("key"), //
				rs.getString("server_error_message"), //
				rs.getString("preview"), //
				rs.getString("content") //
		);
		return new PublicationOutcome(rs.getLong("publication_id"), outcome);
	};

	PublicationRowMapper(JdbcClient db, TextEncryptor textEncryptor) {
		this.textEncryptor = textEncryptor;
		this.db = db;
	}

	@Override
	public Publication mapRow(ResultSet rs, int rowNum) throws SQLException {
		var last = rs.isLast();
		var context = this.readContext(rs.getString("context"));
		var payload = rs.getString("payload");
		var state = rs.getString("state");
		var stateEnum = Publication.State.valueOf(state);
		Assert.notNull(state, "state must not be null");
		Assert.notNull(stateEnum, "stateEnum must not be null");
		var publicationId = rs.getLong("id");
		this.publicationToContext.put(publicationId, context);
		var publication = new Publication( //
				rs.getLong("mogul_id"), //
				publicationId, //
				rs.getString("plugin"), //
				rs.getTimestamp("created"), //
				rs.getTimestamp("published"), //
				context, //
				payload, //
				ReflectionUtils.classForName(rs.getString("payload_class")), //
				stateEnum, this.publicationToOutcomes.computeIfAbsent(publicationId, _ -> new ArrayList<>()), //
				rs.getTimestamp("scheduled"));

		if (last) {
			this.materializeOutcomes();
		}
		return publication;
	}

	private Map<String, String> readContext(String context) {
		var decrypted = this.textEncryptor.decrypt(context);
		return JsonUtils.read(decrypted, this.mapParameterizedTypeReference);
	}

	private void materializeOutcomes() {
		var publicationIds = new ArrayList<>(this.publicationToOutcomes.keySet());
		if (publicationIds.isEmpty()) {
			return;
		}
		var collect = publicationIds.toArray(Long[]::new);
		var sql = " select * from publication_outcome where publication_id  = any(?) ";
		var outcomes = this.db.sql(sql) //
			.params(new SqlArrayValue("bigint", collect)) //
			.query(this.outcomeRowMapper)
			.list();
		this.publicationToOutcomes.forEach((publicationId, list) -> {
			outcomes.stream() //
				.filter(o -> o.publicationId().equals(publicationId)) //
				.forEach(o -> list.add(this.withContent(o.outcome(), this.publicationToContext.get(publicationId))));

			list.sort(Comparator.comparing(Publication.Outcome::created).reversed());
		});

	}

	/**
	 * outcomes written before {@code publication_outcome.content} existed have only the
	 * abbreviated preview. the text that went out is still in the publication's context,
	 * under the outcome's key (the ayrshare plugins key each platform's post by its
	 * platform code, and name the outcome the same way). the context also holds settings
	 * and secrets, so the text is only taken when it abbreviates to exactly the preview
	 * that was recorded: proof that it's the very thing the outcome previewed.
	 */
	static Publication.Outcome withContent(Publication.Outcome outcome, Map<String, String> context) {
		if (outcome.content() != null || outcome.preview() == null || context == null)
			return outcome;
		var candidate = context.get(outcome.key());
		if (candidate == null || !outcome.preview().equals(PublisherPlugin.PublishContext.preview(candidate)))
			return outcome;
		return new Publication.Outcome(outcome.id(), outcome.created(), outcome.success(), outcome.url(), outcome.key(),
				outcome.serverErrorMessage(), outcome.preview(), candidate);
	}

	private record PublicationOutcome(Long publicationId, Publication.Outcome outcome) {
	}

}
