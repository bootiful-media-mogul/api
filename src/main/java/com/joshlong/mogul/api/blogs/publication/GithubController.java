package com.joshlong.mogul.api.blogs.publication;

import com.joshlong.mogul.api.github.GithubClient;
import com.joshlong.mogul.api.mogul.MogulService;
import com.joshlong.mogul.api.settings.Settings;
import org.springframework.graphql.data.method.annotation.Argument;
import org.springframework.graphql.data.method.annotation.QueryMapping;
import org.springframework.stereotype.Controller;
import org.springframework.util.StringUtils;

import java.util.List;

/**
 * what the GitHub publish panel offers, a step at a time: who the token in the settings
 * can write as, their repositories it can write to, and the folders in those. nothing
 * until there's a token.
 */
@Controller
class GithubController {

	private final GithubClient github;

	private final Settings settings;

	private final MogulService mogulService;

	GithubController(GithubClient github, Settings settings, MogulService mogulService) {
		this.github = github;
		this.settings = settings;
		this.mogulService = mogulService;
	}

	/** the token's own account, then its organizations: where to look for a repository */
	@QueryMapping
	List<GithubClient.Owner> githubOwners() {
		var token = this.token();
		return StringUtils.hasText(token) ? this.github.owners(token) : List.of();
	}

	/** the repositories of one of those that the token can write to */
	@QueryMapping
	List<GithubClient.Repository> githubRepositories(@Argument String owner, @Argument Boolean organization) {
		var token = this.token();
		if (!StringUtils.hasText(token) || !StringUtils.hasText(owner))
			return List.of();
		return this.github.repositories(token, new GithubClient.Owner(owner, Boolean.TRUE.equals(organization)));
	}

	/** what's in a folder of one of those repositories, for finding where a post goes */
	@QueryMapping
	List<GithubClient.Entry> githubFolder(@Argument String repository, @Argument String path) {
		var token = this.token();
		if (!StringUtils.hasText(token) || !GithubClient.isRepository(repository))
			return List.of();
		return this.github.folder(token, repository, path);
	}

	// the current mogul's token, from the settings
	private String token() {
		var mogulId = this.mogulService.getCurrentMogul().id();
		return this.settings.getValue(mogulId, GithubBlogPostPublisherPlugin.PLUGIN_NAME,
				GithubBlogPostPublisherPlugin.TOKEN);
	}

}
