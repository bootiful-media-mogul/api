package com.joshlong.mogul.api.github;

import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.header;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.jsonPath;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

/**
 * a post goes into a repository exactly as it's written, at the path the user gives, and
 * the token goes with every request.
 */
class GithubClientTest {

	private static final String CONTENTS = "https://api.github.com/repos/josh/site/contents/";

	private final RestClient.Builder builder = RestClient.builder();

	private final MockRestServiceServer github = MockRestServiceServer.bindTo(this.builder).build();

	private final GithubClient client = new GithubClient(this.builder);

	private static String file(String path, String sha) {
		return """
				{ "path": "%s", "sha": "%s", "html_url": "https://github.com/josh/site/blob/main/%s" }"""
			.formatted(path, sha, path);
	}

	@Test
	void listsOnlyTheRepositoriesTheTokenCanPushTo() {
		this.github.expect(requestTo("https://api.github.com/user/repos?per_page=100&sort=pushed&page=1"))
			.andExpect(header("Authorization", "Bearer t0ken"))
			.andRespond(withSuccess(
					"""
							[ { "full_name": "josh/site", "default_branch": "main", "private": false, "permissions": { "push": true } },
							  { "full_name": "spring/boot", "default_branch": "main", "private": false, "permissions": { "push": false } },
							  { "full_name": "josh/drafts", "default_branch": "trunk", "private": true, "permissions": { "push": true } } ]
							""",
					MediaType.APPLICATION_JSON));
		var repositories = this.client.repositories("t0ken");
		this.github.verify();
		assertEquals(List.of(new GithubClient.Repository("josh/site", "main", false),
				new GithubClient.Repository("josh/drafts", "trunk", true)), repositories);
	}

	@Test
	void writesANewFileExactlyAsItIs() {
		var markdown = "---\ntitle: Héllo\n---\n\n# Héllo, world\n";
		this.github.expect(requestTo(CONTENTS + "_posts/2026-12-10-hello.md"))
			.andExpect(method(HttpMethod.GET))
			.andRespond(withStatus(HttpStatus.NOT_FOUND));
		this.github.expect(requestTo(CONTENTS + "_posts/2026-12-10-hello.md"))
			.andExpect(method(HttpMethod.PUT))
			.andExpect(header("Authorization", "Bearer t0ken"))
			.andExpect(jsonPath("$.message").value("Publish \"Hello\" from Mogul"))
			.andExpect(jsonPath("$.content")
				.value(Base64.getEncoder().encodeToString(markdown.getBytes(StandardCharsets.UTF_8))))
			// a new file has no version to replace
			.andExpect(jsonPath("$.sha").doesNotExist())
			.andRespond(withSuccess("{ \"content\": " + file("_posts/2026-12-10-hello.md", "new") + " }",
					MediaType.APPLICATION_JSON));
		var written = this.client.write("t0ken", "josh/site", "/_posts//2026-12-10-hello.md ",
				markdown.getBytes(StandardCharsets.UTF_8), "Publish \"Hello\" from Mogul");
		this.github.verify();
		assertEquals(URI.create("https://github.com/josh/site/blob/main/_posts/2026-12-10-hello.md"),
				written.htmlUrl());
	}

	@Test
	void writesANewVersionOfAFileThatsThere() {
		this.github.expect(requestTo(CONTENTS + "content/blog/hello.md"))
			.andExpect(method(HttpMethod.GET))
			.andRespond(withSuccess(file("content/blog/hello.md", "abc123"), MediaType.APPLICATION_JSON));
		this.github.expect(requestTo(CONTENTS + "content/blog/hello.md"))
			.andExpect(method(HttpMethod.PUT))
			.andExpect(jsonPath("$.sha").value("abc123"))
			.andRespond(withSuccess("{ \"content\": " + file("content/blog/hello.md", "def456") + " }",
					MediaType.APPLICATION_JSON));
		var written = this.client.write("t0ken", "josh/site", "content/blog/hello.md", "updated".getBytes(),
				"Publish again");
		this.github.verify();
		assertEquals("def456", written.sha());
	}

	@Test
	void deletesAFileAndCountsOneThatsGoneAlreadyAsDeleted() {
		this.github.expect(requestTo(CONTENTS + "_posts/hello.md"))
			.andExpect(method(HttpMethod.GET))
			.andRespond(withSuccess(file("_posts/hello.md", "abc123"), MediaType.APPLICATION_JSON));
		this.github.expect(requestTo(CONTENTS + "_posts/hello.md"))
			.andExpect(method(HttpMethod.DELETE))
			.andExpect(jsonPath("$.sha").value("abc123"))
			.andExpect(jsonPath("$.message").value("Unpublish"))
			.andRespond(withSuccess("{}", MediaType.APPLICATION_JSON));
		assertTrue(this.client.delete("t0ken", "josh/site", "_posts/hello.md", "Unpublish"));
		this.github.verify();

		this.github.reset();
		this.github.expect(requestTo(CONTENTS + "_posts/hello.md"))
			.andExpect(method(HttpMethod.GET))
			.andRespond(withStatus(HttpStatus.NOT_FOUND));
		assertTrue(this.client.delete("t0ken", "josh/site", "_posts/hello.md", "Unpublish"));
		this.github.verify();
	}

	@Test
	void encodesEachSegmentOfThePathButKeepsItsSlashes() {
		this.github.expect(requestTo(CONTENTS + "my%20posts/caf%C3%A9.md"))
			.andExpect(method(HttpMethod.GET))
			.andRespond(withStatus(HttpStatus.NOT_FOUND));
		assertTrue(this.client.file("t0ken", "josh/site", "my posts/café.md").isEmpty());
		this.github.verify();
	}

	@Test
	void takesOnlyAnOwnerAndNameAndAPlainPathToAFile() {
		assertTrue(GithubClient.isRepository("josh/site"));
		assertTrue(GithubClient.isRepository("bootiful-media-mogul/joshlong.github.io"));
		assertFalse(GithubClient.isRepository("josh"));
		assertFalse(GithubClient.isRepository("josh/site/extra"));
		assertFalse(GithubClient.isRepository(null));

		assertEquals("_posts/a.md", GithubClient.normalizePath(" /_posts//a.md/ "));
		assertNull(GithubClient.normalizePath("../secrets"));
		assertNull(GithubClient.normalizePath("_posts/./a.md"));
		assertNull(GithubClient.normalizePath("  /  "));
		assertThrows(IllegalStateException.class, () -> this.client.file("t0ken", "josh/site", "../x"));
	}

}
