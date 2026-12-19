package com.joshlong.mogul.api.blogs.publication;

import com.joshlong.mogul.api.Publication;
import com.joshlong.mogul.api.PublisherPlugin;
import com.joshlong.mogul.api.blogs.BlogService;
import com.joshlong.mogul.api.blogs.Post;
import com.joshlong.mogul.api.publications.PublicationService;
import com.joshlong.mogul.api.settings.Settings;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import java.net.URI;
import java.net.URL;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.*;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

class MicropubBlogPostPublisherPluginTest {

	private static final String ENDPOINT = "https://example.com/micropub";

	private final Post post = new Post(1L, 42L, "Hello", new Date(0), "# hi\n\nbody", true, true, Map.of(), "a summary",
			null, 7L);

	private final BlogService blogService = Mockito.mock(BlogService.class);

	private final PublicationService publicationService = Mockito.mock(PublicationService.class);

	private final RestClient.Builder builder = RestClient.builder();

	private final MockRestServiceServer server = MockRestServiceServer.bindTo(this.builder).build();

	@SuppressWarnings("unchecked")
	private MicropubBlogPostPublisherPlugin plugin() {
		Mockito.when(this.blogService.getPostById(42L)).thenReturn(this.post);
		var provider = (ObjectProvider<PublicationService>) Mockito.mock(ObjectProvider.class);
		Mockito.when(provider.getObject()).thenReturn(this.publicationService);
		return new MicropubBlogPostPublisherPlugin(this.builder, this.blogService, Mockito.mock(Settings.class),
				provider);
	}

	private PublisherPlugin.PublishContext<Post> context() {
		return PublisherPlugin.PublishContext.of(1L, this.post,
				new HashMap<>(Map.of("endpoint", ENDPOINT, "token", "s3cr3t")));
	}

	@Test
	void createsAnEntry() {
		var plugin = plugin();
		Mockito.when(this.publicationService.getPublicationsByPublicationKeyAndClass(42L, Post.class))
			.thenReturn(List.of());
		this.server.expect(requestTo(ENDPOINT))
			.andExpect(method(HttpMethod.POST))
			.andExpect(header("Authorization", "Bearer s3cr3t"))
			.andExpect(jsonPath("$.type[0]").value("h-entry"))
			.andExpect(jsonPath("$.properties.name[0]").value("Hello"))
			.andExpect(jsonPath("$.properties.content[0]").value("# hi\n\nbody"))
			.andExpect(jsonPath("$.properties.summary[0]").value("a summary"))
			.andExpect(jsonPath("$.properties.published[0]").value("1970-01-01T00:00:00Z"))
			.andRespond(withStatus(HttpStatus.CREATED).location(URI.create("/posts/hello")));
		var context = context();
		assertThat(plugin.canPublish(context)).isTrue();
		plugin.publish(context);
		this.server.verify();
		assertThat(context.outcomes()).singleElement().satisfies(o -> {
			assertThat(o.success()).isTrue();
			assertThat(o.uri()).isEqualTo(URI.create("https://example.com/posts/hello"));
		});
	}

	@Test
	void updatesWhatWasPublishedBefore() throws Exception {
		var plugin = plugin();
		var outcome = new Publication.Outcome(1, new Date(), true, new URL("https://example.com/posts/hello"),
				"micropub", null, null, null);
		var previous = new Publication(1L, 9L, "micropub", new Date(), new Date(), Map.of(), "42", Post.class,
				Publication.State.PUBLISHED, List.of(outcome), null);
		Mockito.when(this.publicationService.getPublicationsByPublicationKeyAndClass(42L, Post.class))
			.thenReturn(List.of(previous));
		this.server.expect(requestTo(ENDPOINT))
			.andExpect(jsonPath("$.action").value("update"))
			.andExpect(jsonPath("$.url").value("https://example.com/posts/hello"))
			.andExpect(jsonPath("$.replace.name[0]").value("Hello"))
			.andRespond(withSuccess());
		var context = context();
		plugin.publish(context);
		this.server.verify();
		assertThat(context.outcomes()).singleElement().satisfies(o -> assertThat(o.success()).isTrue());
	}

	@Test
	void reportsARefusal() {
		var plugin = plugin();
		Mockito.when(this.publicationService.getPublicationsByPublicationKeyAndClass(42L, Post.class))
			.thenReturn(List.of());
		this.server.expect(requestTo(ENDPOINT)).andRespond(withStatus(HttpStatus.UNAUTHORIZED));
		var context = context();
		plugin.publish(context);
		assertThat(context.outcomes()).singleElement().satisfies(o -> assertThat(o.success()).isFalse());
	}

	@Test
	void endpointsMustBeWebUrls() {
		assertThat(MicropubBlogPostPublisherPlugin.endpoint("ftp://x/y")).isNull();
		assertThat(MicropubBlogPostPublisherPlugin.endpoint("not a url")).isNull();
		assertThat(MicropubBlogPostPublisherPlugin.endpoint(" https://x.com/micropub ")).hasHost("x.com");
	}

}
