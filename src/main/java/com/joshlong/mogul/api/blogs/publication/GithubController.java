package com.joshlong.mogul.api.blogs.publication;

import com.joshlong.mogul.api.github.GithubClient;
import com.joshlong.mogul.api.mogul.MogulService;
import com.joshlong.mogul.api.settings.Settings;
import org.springframework.graphql.data.method.annotation.QueryMapping;
import org.springframework.stereotype.Controller;
import org.springframework.util.StringUtils;

import java.util.List;

/**
 * what the GitHub publish panel offers: the repositories the token in the settings can
 * write to. none until there's a token.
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

	@QueryMapping
	List<GithubClient.Repository> githubRepositories() {
		var mogulId = this.mogulService.getCurrentMogul().id();
		var token = this.settings.getValue(mogulId, GithubBlogPostPublisherPlugin.PLUGIN_NAME,
				GithubBlogPostPublisherPlugin.TOKEN);
		return StringUtils.hasText(token) ? this.github.repositories(token) : List.of();
	}

}
