package com.joshlong.mogul.api.github;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aot.hint.annotation.RegisterReflectionForBinding;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;
import org.springframework.web.util.UriUtils;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.JsonNodeFactory;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * the little of GitHub's REST API that writing a file into a repository takes: which
 * repositories a token can write to, and creating, updating, and deleting one file in
 * one. every call is made with the token it's given, so nothing here belongs to any one
 * mogul.
 */
@Component
@RegisterReflectionForBinding({ GithubClient.Owner.class, GithubClient.Repository.class,
		GithubClient.RepositoryFile.class, GithubClient.Entry.class })
public class GithubClient {

	private static final String API = "https://api.github.com";

	// owner/name, as GitHub allows them: letters, digits, and - _ .
	private static final Pattern REPOSITORY = Pattern.compile("^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$");

	// at most this many pages of 100 of anything: an owner's repositories, newest pushed
	// first, or a token's organizations
	private static final int MAX_PAGES = 5;

	private final Logger log = LoggerFactory.getLogger(getClass());

	private final RestClient http;

	public GithubClient() {
		this(RestClient.builder());
	}

	// a builder of its own lets a test see what's sent without anything going to GitHub
	GithubClient(RestClient.Builder builder) {
		this.http = builder //
			.defaultHeader(HttpHeaders.ACCEPT, "application/vnd.github+json")
			.defaultHeader("X-GitHub-Api-Version", "2022-11-28")
			.build();
	}

	/** an account a token can write as: its own, or an organization it belongs to */
	public record Owner(String login, boolean organization) {
	}

	/** a repository the token can push to */
	public record Repository(String fullName, String defaultBranch, boolean isPrivate) {
	}

	/** a file in a repository, as GitHub has it now */
	public record RepositoryFile(String path, String sha, URI htmlUrl) {
	}

	/**
	 * something in a folder of a repository: a {@code dir} or a {@code file} (or, rarely,
	 * a {@code symlink} or {@code submodule})
	 */
	public record Entry(String name, String path, String type) {
	}

	/** whether {@code repository} is an {@code owner/name} */
	public static boolean isRepository(String repository) {
		return StringUtils.hasText(repository) && REPOSITORY.matcher(repository.trim()).matches();
	}

	/**
	 * a path in a repository, as typed: surrounding whitespace and slashes and doubled
	 * slashes go, and anything that isn't a plain path to a file (empty, or with a
	 * {@code .} or {@code ..} segment) is null.
	 */
	public static String normalizePath(String path) {
		if (!StringUtils.hasText(path))
			return null;
		var segments = Stream.of(path.trim().split("/")).filter(StringUtils::hasText).toList();
		if (segments.isEmpty() || segments.stream().anyMatch(s -> s.equals(".") || s.equals("..")))
			return null;
		return String.join("/", segments);
	}

	/**
	 * who {@code token} can write as: its own account first, then the organizations it
	 * belongs to, by name. each is somewhere to look for a repository, which keeps any
	 * one list short.
	 */
	public List<Owner> owners(String token) {
		var me = this.http.get()
			.uri(URI.create(API + "/user"))
			.headers(h -> h.setBearerAuth(token))
			.retrieve()
			.body(JsonNode.class);
		Assert.state(me != null && me.has("login"), "GitHub didn't say who the token belongs to");
		var owners = new ArrayList<Owner>();
		owners.add(new Owner(me.path("login").asString(), false));
		var organizations = new ArrayList<Owner>();
		for (var page = 1; page <= MAX_PAGES; page++) {
			var json = this.page(token, "/user/orgs?per_page=100&page=" + page);
			for (var org : json)
				organizations.add(new Owner(org.path("login").asString(), true));
			if (json.size() < 100)
				break;
		}
		organizations.sort(Comparator.comparing(o -> o.login().toLowerCase()));
		owners.addAll(organizations);
		return owners;
	}

	/**
	 * the repositories of {@code owner} (the token's own account, or one of its
	 * organizations) that {@code token} can push to, most recently pushed first
	 */
	public List<Repository> repositories(String token, Owner owner) {
		Assert.state(owner != null && StringUtils.hasText(owner.login()) && !owner.login().contains("/"),
				"[" + owner + "] isn't an account or an organization");
		var path = owner.organization()
				? "/orgs/" + UriUtils.encodePathSegment(owner.login(), StandardCharsets.UTF_8) + "/repos?sort=pushed"
				: "/user/repos?affiliation=owner&sort=pushed";
		var repositories = new ArrayList<Repository>();
		for (var page = 1; page <= MAX_PAGES; page++) {
			var json = this.page(token, path + "&per_page=100&page=" + page);
			for (var repo : json) {
				var permissions = repo.get("permissions");
				var canPush = permissions != null && permissions.path("push").asBoolean(false);
				if (canPush)
					repositories.add(new Repository(repo.path("full_name").asString(),
							repo.path("default_branch").asString(), repo.path("private").asBoolean(false)));
			}
			if (json.size() < 100)
				break;
		}
		return repositories;
	}

	// one page of a list, or none
	private JsonNode page(String token, String pathAndQuery) {
		var json = this.http.get()
			.uri(URI.create(API + pathAndQuery))
			.headers(h -> h.setBearerAuth(token))
			.retrieve()
			.body(JsonNode.class);
		return json != null && json.isArray() ? json : JsonNodeFactory.instance.arrayNode();
	}

	/**
	 * what's in the folder at {@code folder} (blank for the top of the repository),
	 * folders first, then by name. a folder that isn't there yet is empty: writing a file
	 * into it makes it.
	 */
	public List<Entry> folder(String token, String repository, String folder) {
		var path = normalizePath(folder);
		if (StringUtils.hasText(folder) && path == null)
			return List.of();
		try {
			var json = this.http.get()
				.uri(path == null ? root(repository) : contents(repository, path))
				.headers(h -> h.setBearerAuth(token))
				.retrieve()
				.body(JsonNode.class);
			// a path to a file answers with the file, and has nothing in it
			if (json == null || !json.isArray())
				return List.of();
			var entries = new ArrayList<Entry>();
			for (var entry : json)
				entries.add(new Entry(entry.path("name").asString(), entry.path("path").asString(),
						entry.path("type").asString()));
			entries.sort(Comparator.comparing((Entry e) -> !e.type().equals("dir"))
				.thenComparing(e -> e.name().toLowerCase()));
			return entries;
		} //
		catch (HttpClientErrorException.NotFound notFound) {
			return List.of();
		}
	}

	/** the file at {@code path}, if there is one */
	public Optional<RepositoryFile> file(String token, String repository, String path) {
		try {
			var json = this.http.get()
				.uri(contents(repository, path))
				.headers(h -> h.setBearerAuth(token))
				.retrieve()
				.body(JsonNode.class);
			// a directory comes back as an array, and isn't a file to write over
			if (json == null || !json.isObject())
				return Optional.empty();
			return Optional.of(fileFrom(json));
		} //
		catch (HttpClientErrorException.NotFound notFound) {
			return Optional.empty();
		}
	}

	/**
	 * writes {@code content}, exactly, to {@code path}: a new file, or a new version of
	 * the one that's there, in one commit on the repository's default branch.
	 */
	public RepositoryFile write(String token, String repository, String path, byte[] content, String message) {
		var existing = this.file(token, repository, path);
		var body = new HashMap<String, Object>();
		body.put("message", message);
		body.put("content", Base64.getEncoder().encodeToString(content));
		existing.ifPresent(file -> body.put("sha", file.sha()));
		this.log.debug("{} {} in {}", existing.isPresent() ? "updating" : "creating", path, repository);
		var json = this.http.put()
			.uri(contents(repository, path))
			.headers(h -> h.setBearerAuth(token))
			.contentType(MediaType.APPLICATION_JSON)
			.body(body)
			.retrieve()
			.body(JsonNode.class);
		Assert.state(json != null && json.has("content"), "GitHub didn't say what it wrote to " + path);
		return fileFrom(json.get("content"));
	}

	/**
	 * deletes the file at {@code path} in one commit. true if it's gone, including when
	 * it already was.
	 */
	public boolean delete(String token, String repository, String path, String message) {
		var existing = this.file(token, repository, path);
		if (existing.isEmpty())
			return true;
		this.http.method(HttpMethod.DELETE)
			.uri(contents(repository, path))
			.headers(h -> h.setBearerAuth(token))
			.contentType(MediaType.APPLICATION_JSON)
			.body(Map.of("message", message, "sha", existing.get().sha()))
			.retrieve()
			.toBodilessEntity();
		return true;
	}

	private static RepositoryFile fileFrom(JsonNode json) {
		return new RepositoryFile(json.path("path").asString(), json.path("sha").asString(),
				URI.create(json.path("html_url").asString()));
	}

	private static URI root(String repository) {
		Assert.state(isRepository(repository), "[" + repository + "] isn't an owner/name");
		return URI.create(API + "/repos/" + repository.trim() + "/contents");
	}

	// each segment encoded on its own, so the path's slashes stay slashes
	private static URI contents(String repository, String path) {
		Assert.state(isRepository(repository), "[" + repository + "] isn't an owner/name");
		var normalized = normalizePath(path);
		Assert.state(normalized != null, "[" + path + "] isn't a path to a file");
		var encoded = Stream.of(normalized.split("/"))
			.map(segment -> UriUtils.encodePathSegment(segment, StandardCharsets.UTF_8))
			.collect(Collectors.joining("/"));
		return URI.create(API + "/repos/" + repository.trim() + "/contents/" + encoded);
	}

}
