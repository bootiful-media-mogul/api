package com.joshlong.mogul.api.blogs.publication;

import com.joshlong.mogul.api.Publication;
import com.joshlong.mogul.api.blogs.BlogService;
import com.joshlong.mogul.api.blogs.Post;
import com.joshlong.mogul.api.publications.PublicationService;
import com.joshlong.mogul.api.settings.Settings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestClientResponseException;

import java.net.URI;
import java.time.format.DateTimeFormatter;
import java.time.ZoneOffset;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * publishes a post to any site that speaks <a href="https://www.w3.org/TR/micropub/">
 * Micropub</a>: one endpoint, a bearer token, and an {@code h-entry} whose properties are
 * each an array of strings. the post's title goes as {@code name}, its markdown as
 * {@code content}, its summary as {@code summary}. the site answers a create with the new
 * post's URL in {@code Location}; publishing the same post again updates the post at that
 * URL, and unpublishing deletes it.
 */
@Component(MicropubBlogPostPublisherPlugin.PLUGIN_NAME)
class MicropubBlogPostPublisherPlugin implements BlogPostPublisherPlugin {

	static final String PLUGIN_NAME = "micropub";

	/** the site's Micropub endpoint, like {@code https://example.com/micropub} */
	static final String ENDPOINT = "endpoint";

	/** sent as {@code Authorization: Bearer <token>} */
	static final String TOKEN = "token";

	private final Logger log = LoggerFactory.getLogger(getClass());

	private final RestClient http;

	private final BlogService blogService;

	private final Settings settings;

	// lazily: the publication service is built from the plugins
	private final ObjectProvider<PublicationService> publicationService;

	MicropubBlogPostPublisherPlugin(RestClient.Builder http, BlogService blogService, Settings settings,
			ObjectProvider<PublicationService> publicationService) {
		this.http = http.build();
		this.blogService = blogService;
		this.settings = settings;
		this.publicationService = publicationService;
	}

	@Override
	public String name() {
		return PLUGIN_NAME;
	}

	@Override
	public Set<PublisherSetting> pluginSettings() {
		return Set.of(new PublisherSetting(true, ENDPOINT), new PublisherSetting(true, TOKEN));
	}

	@Override
	public boolean canPublish(PublishContext<Post> publishContext) {
		return BlogPostPublisherPlugin.super.canPublish(publishContext)
				&& endpoint(publishContext.context().get(ENDPOINT)) != null;
	}

	@Override
	public void publish(PublishContext<Post> publishContext) {
		var context = publishContext.context();
		var endpoint = endpoint(context.get(ENDPOINT));
		// the post as it is now, not as it was when the publication was asked for
		var post = this.blogService.getPostById(publishContext.payload().id());
		var existing = this.previousUrl(post);
		try {
			var url = existing == null ? this.create(endpoint, context.get(TOKEN), post)
					: this.update(endpoint, context.get(TOKEN), existing, post);
			if (url == null) {
				publishContext.failure(PLUGIN_NAME, "the site took the post but didn't say where it is", post.title());
				return;
			}
			publishContext.success(PLUGIN_NAME, url, post.title());
		} //
		catch (RestClientResponseException e) {
			this.log.warn("couldn't publish post {} to {}", post.id(), endpoint, e);
			publishContext.failure(PLUGIN_NAME, problem(e), post.title());
		} //
		catch (RestClientException e) {
			this.log.warn("couldn't reach {} for post {}", endpoint, post.id(), e);
			publishContext.failure(PLUGIN_NAME, "couldn't reach " + endpoint + " (" + e.getMessage() + ")",
					post.title());
		}
	}

	@Override
	public boolean unpublish(UnpublishContext<Post> unpublishContext) {
		var publication = unpublishContext.publication();
		var url = url(publication);
		if (url == null)
			return false;
		var context = unpublishContext.context();
		var endpoint = endpoint(this.current(publication.mogulId(), ENDPOINT, context));
		var token = this.current(publication.mogulId(), TOKEN, context);
		if (endpoint == null || !StringUtils.hasText(token))
			return false;
		try {
			this.action(endpoint, token, Map.of("action", "delete", "url", url.toString()));
			return true;
		} //
		catch (RestClientException e) {
			this.log.warn("couldn't delete {} through {}", url, endpoint, e);
			return false;
		}
	}

	// h-entry, as JSON: every property an array
	static Map<String, Object> properties(Post post) {
		var properties = new LinkedHashMap<String, Object>();
		if (StringUtils.hasText(post.title()))
			properties.put("name", List.of(post.title()));
		properties.put("content", List.of(Objects.requireNonNullElse(post.content(), "")));
		if (StringUtils.hasText(post.summary()))
			properties.put("summary", List.of(post.summary()));
		return properties;
	}

	private URI create(URI endpoint, String token, Post post) {
		var properties = properties(post);
		if (post.created() != null)
			properties.put("published", List.of(DateTimeFormatter.ISO_OFFSET_DATE_TIME
				.format(post.created().toInstant().atOffset(ZoneOffset.UTC))));
		var response = this.http.post()
			.uri(endpoint)
			.header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
			.contentType(MediaType.APPLICATION_JSON)
			.body(Map.of("type", List.of("h-entry"), "properties", properties))
			.retrieve()
			.toBodilessEntity();
		var location = response.getHeaders().getLocation();
		return location == null ? null : endpoint.resolve(location);
	}

	private URI update(URI endpoint, String token, URI url, Post post) {
		this.action(endpoint, token, Map.of("action", "update", "url", url.toString(), "replace", properties(post)));
		return url;
	}

	private void action(URI endpoint, String token, Map<String, Object> body) {
		this.http.post()
			.uri(endpoint)
			.header(HttpHeaders.AUTHORIZATION, "Bearer " + token)
			.contentType(MediaType.APPLICATION_JSON)
			.body(body)
			.retrieve()
			.toBodilessEntity();
	}

	/**
	 * where this post went the last time it was published through Micropub, if it's still
	 * there
	 */
	private URI previousUrl(Post post) {
		var publications = this.publicationService.getObject()
			.getPublicationsByPublicationKeyAndClass(post.id(), Post.class);
		return publications.stream()
			.filter(p -> PLUGIN_NAME.equals(p.plugin()) && p.state() == Publication.State.PUBLISHED)
			.sorted(Comparator.comparing(Publication::created, Comparator.nullsFirst(Comparator.naturalOrder()))
				.reversed())
			.map(MicropubBlogPostPublisherPlugin::url)
			.filter(Objects::nonNull)
			.findFirst()
			.orElse(null);
	}

	private static URI url(Publication publication) {
		if (publication.outcomes() == null)
			return null;
		return publication.outcomes()
			.stream()
			.filter(o -> o.success() && o.url() != null)
			.map(o -> URI.create(o.url().toString()))
			.findFirst()
			.orElse(null);
	}

	// the setting now, which may be newer than the one the post went out with
	private String current(Long mogulId, String name, Map<String, String> context) {
		var current = this.settings.getValue(mogulId, PLUGIN_NAME, name);
		return StringUtils.hasText(current) ? current : context.get(name);
	}

	/** an http(s) URL, or null */
	static URI endpoint(String value) {
		if (!StringUtils.hasText(value))
			return null;
		try {
			var uri = URI.create(value.trim());
			var scheme = uri.getScheme();
			return ("https".equalsIgnoreCase(scheme) || "http".equalsIgnoreCase(scheme)) && uri.getHost() != null ? uri
					: null;
		} //
		catch (IllegalArgumentException e) {
			return null;
		}
	}

	private static String problem(RestClientResponseException e) {
		var status = e.getStatusCode().value();
		var hint = switch (status) {
			case 401 -> "the token in the settings is wrong or has expired";
			case 403 -> "the token isn't allowed to do that (it needs the create, update, and delete scopes)";
			case 400 -> "the site didn't accept the post";
			default -> "the site turned it down";
		};
		return hint + " (" + status + ": " + e.getResponseBodyAsString() + ")";
	}

}
