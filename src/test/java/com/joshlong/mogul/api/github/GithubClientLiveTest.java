package com.joshlong.mogul.api.github;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * the client against the real GitHub: publish, publish again, and unpublish a post in a
 * throwaway repository. it runs only when told which, since it makes real commits:
 *
 * <pre>
 * MOGUL_GITHUB_LIVE_TOKEN=... MOGUL_GITHUB_LIVE_REPOSITORY=owner/name ./mvnw test -Dtest=GithubClientLiveTest
 * </pre>
 *
 * a file is what was sent, byte for byte, exactly when GitHub's sha for it is the git
 * blob hash of those bytes.
 */
@EnabledIfEnvironmentVariable(named = "MOGUL_GITHUB_LIVE_TOKEN", matches = ".+")
@EnabledIfEnvironmentVariable(named = "MOGUL_GITHUB_LIVE_REPOSITORY", matches = ".+/.+")
class GithubClientLiveTest {

	private final String token = System.getenv("MOGUL_GITHUB_LIVE_TOKEN");

	private final String repository = System.getenv("MOGUL_GITHUB_LIVE_REPOSITORY");

	private final GithubClient github = new GithubClient();

	private static String blobSha(byte[] content) throws Exception {
		var digest = MessageDigest.getInstance("SHA-1");
		digest.update(("blob " + content.length + "\0").getBytes(StandardCharsets.UTF_8));
		return HexFormat.of().formatHex(digest.digest(content));
	}

	@Test
	void publishesPublishesAgainAndUnpublishesAPostExactlyAsWritten() throws Exception {
		var owner = this.github.owners(this.token).get(0);
		assertTrue(this.repository.startsWith(owner.login() + "/"), "the test repository should be the token's own");
		assertTrue(
				this.github.repositories(this.token, owner)
					.stream()
					.anyMatch(r -> r.fullName().equals(this.repository)),
				"the token should be able to push to " + this.repository);

		var path = "_posts/2026-12-11-mogul-live-test.md";
		var first = """
				---
				layout: post
				title: "Mogul's live test: café ☕"
				---

				Written by **Mogul**, untouched. A link: https://spring.io/blog
				""".getBytes(StandardCharsets.UTF_8);
		var written = this.github.write(this.token, this.repository, path, first, "Publish \"live test\" from Mogul");
		assertEquals(blobSha(first), written.sha(), "the file should be exactly what was sent");
		assertEquals(path, written.path());

		var second = (new String(first, StandardCharsets.UTF_8) + "\nAn edit.\n").getBytes(StandardCharsets.UTF_8);
		var rewritten = this.github.write(this.token, this.repository, path, second, "Publish \"live test\" again");
		assertEquals(blobSha(second), rewritten.sha(), "publishing again should replace the file");
		assertNotEquals(written.sha(), rewritten.sha());

		// a path with a space and an accent, which have to be encoded on the way
		var odd = "drafts/café notes.md";
		var oddFile = this.github.write(this.token, this.repository, odd, first, "Publish to an odd path");
		assertEquals(odd, oddFile.path());

		assertTrue(this.github.delete(this.token, this.repository, path, "Unpublish \"live test\""));
		assertTrue(this.github.file(this.token, this.repository, path).isEmpty(), "unpublishing should remove it");
		assertTrue(this.github.delete(this.token, this.repository, path, "Unpublish again"),
				"a file that's gone already counts as deleted");
		// the odd one stays, to look at on GitHub

		// the top of the repository: the folder the odd one went into comes first
		var top = this.github.folder(this.token, this.repository, "");
		assertEquals(new GithubClient.Entry("drafts", "drafts", "dir"), top.get(0));
		assertTrue(top.stream().anyMatch(e -> e.path().equals("README.md") && e.type().equals("file")));
		assertTrue(this.github.folder(this.token, this.repository, "drafts")
			.contains(new GithubClient.Entry("café notes.md", odd, "file")));
	}

}
