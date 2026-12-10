package com.joshlong.mogul.api.blogs.publication;

import com.joshlong.mogul.api.blogs.BlogService;
import com.joshlong.mogul.api.blogs.Post;
import com.joshlong.mogul.api.github.GithubClient;
import com.joshlong.mogul.api.settings.Settings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.client.RestClientResponseException;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;

/**
 * writes a post into a git repository on GitHub, exactly as it's written: no front matter
 * added, nothing converted, because every site generator wants its own. the user picks
 * the repository and the path to the file when they publish; publishing again writes over
 * the file, and unpublishing deletes it, each in a commit of its own. GitHub Pages, or
 * whatever builds the site, takes it from there.
 */
@Component(GithubBlogPostPublisherPlugin.PLUGIN_NAME)
class GithubBlogPostPublisherPlugin implements BlogPostPublisherPlugin {

	static final String PLUGIN_NAME = "github";

	/** a personal access token that can write to the repositories it's used with */
	static final String TOKEN = "token";

	/** the repository, {@code owner/name}, from the publish panel */
	static final String REPOSITORY = "repository";

	/** the path to the file in the repository, from the publish panel */
	static final String PATH = "path";

	private final Logger log = LoggerFactory.getLogger(getClass());

	private final GithubClient github;

	private final BlogService blogService;

	private final Settings settings;

	GithubBlogPostPublisherPlugin(GithubClient github, BlogService blogService, Settings settings) {
		this.github = github;
		this.blogService = blogService;
		this.settings = settings;
	}

	@Override
	public String name() {
		return PLUGIN_NAME;
	}

	@Override
	public Set<PublisherSetting> pluginSettings() {
		return Set.of(new PublisherSetting(true, TOKEN));
	}

	// configured is a token; publishable is that, and somewhere to put the post
	@Override
	public boolean canPublish(PublishContext<Post> publishContext) {
		var context = publishContext.context();
		return BlogPostPublisherPlugin.super.canPublish(publishContext)
				&& GithubClient.isRepository(context.get(REPOSITORY))
				&& GithubClient.normalizePath(context.get(PATH)) != null;
	}

	@Override
	public void publish(PublishContext<Post> publishContext) {
		var context = publishContext.context();
		var repository = context.get(REPOSITORY).trim();
		var path = GithubClient.normalizePath(context.get(PATH));
		// the post as it is now, not as it was when the publication was asked for
		var post = this.blogService.getPostById(publishContext.payload().id());
		try {
			var file = this.github.write(context.get(TOKEN), repository, path,
					post.content().getBytes(StandardCharsets.UTF_8), message("Publish", post));
			publishContext.success(PLUGIN_NAME, file.htmlUrl(), repository + "/" + file.path());
		} //
		catch (RestClientResponseException e) {
			this.log.warn("couldn't write post {} to {} in {}", post.id(), path, repository, e);
			publishContext.failure(PLUGIN_NAME, problem(e), repository + "/" + path);
		}
	}

	@Override
	public boolean unpublish(UnpublishContext<Post> unpublishContext) {
		var context = unpublishContext.context();
		var publication = unpublishContext.publication();
		var repository = context.get(REPOSITORY);
		var path = GithubClient.normalizePath(context.get(PATH));
		if (!GithubClient.isRepository(repository) || path == null)
			return false;
		var token = this.token(publication.mogulId(), context);
		if (!StringUtils.hasText(token))
			return false;
		var post = this.blogService.getPostById(Long.parseLong(publication.payload()));
		return this.github.delete(token, repository.trim(), path, message("Unpublish", post));
	}

	// the token in the settings now, which may be newer than the one the post went out
	// with
	private String token(Long mogulId, Map<String, String> context) {
		var current = this.settings.getValue(mogulId, PLUGIN_NAME, TOKEN);
		return StringUtils.hasText(current) ? current : context.get(TOKEN);
	}

	private static String message(String verb, Post post) {
		var title = post == null || !StringUtils.hasText(post.title()) ? "a post" : "\"" + post.title() + "\"";
		return verb + " " + title + " from Mogul";
	}

	// what to tell the user: GitHub's own message says what was wrong
	private static String problem(RestClientResponseException e) {
		var status = e.getStatusCode().value();
		var hint = switch (status) {
			case 401 -> "the token in the settings is wrong or has expired";
			case 403, 404 -> "the token can't write to that repository";
			case 409, 422 -> "GitHub wouldn't take the file at that path";
			default -> "GitHub turned it down";
		};
		return hint + " (" + status + ": " + e.getResponseBodyAsString() + ")";
	}

}
