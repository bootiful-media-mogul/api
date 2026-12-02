package com.joshlong.mogul.api;

import com.joshlong.mogul.api.blogs.BlogService;
import com.joshlong.mogul.api.mogul.MogulService;
import com.joshlong.mogul.api.podcasts.PodcastService;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.web.reactive.server.WebTestClient;
import org.springframework.test.web.servlet.client.MockMvcWebTestClient;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.context.WebApplicationContext;
import org.testcontainers.elasticsearch.ElasticsearchContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.rabbitmq.RabbitMQContainer;
import org.testcontainers.utility.DockerImageName;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.security.test.web.servlet.setup.SecurityMockMvcConfigurers.springSecurity;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;

/**
 * a blog with thousands of posts and a podcast with a thousand episodes, paged through
 * end to end over graphql, newest first, the way the studio and the clip apps do it (see
 * {@link NewestFirst}). it brings its own postgres, rabbitmq and elasticsearch, in
 * containers, so it needs neither the local database nor anything real.
 */
@SpringBootTest(properties = "mogul.storage.aws.region=us-east-1")
@Import(NewestFirstGraphQlTest.Infrastructure.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class NewestFirstGraphQlTest {

	@TestConfiguration(proxyBeanMethods = false)
	static class Infrastructure {

		@Bean
		@ServiceConnection
		PostgreSQLContainer postgres() {
			return new PostgreSQLContainer(
					DockerImageName.parse("pgvector/pgvector:pg16").asCompatibleSubstituteFor("postgres"));
		}

		@Bean
		@ServiceConnection
		RabbitMQContainer rabbit() {
			return new RabbitMQContainer("rabbitmq:4-management");
		}

		@Bean
		@ServiceConnection
		ElasticsearchContainer elasticsearch() {
			return new ElasticsearchContainer("docker.elastic.co/elasticsearch/elasticsearch:9.4.8")
				.withEnv("xpack.security.enabled", "false")
				.withEnv("ES_JAVA_OPTS", "-Xms512m -Xmx512m");
		}

	}

	private static final String OWNER = "newest-first-graphql-test|owner";

	private static final String INTRUDER = "newest-first-graphql-test|intruder";

	private static final int POSTS = 5000;

	private static final int EPISODES = 1000;

	// what the studio asks for
	private static final String POSTS_PAGE = """
			query ($blogId: Int, $first: Int, $after: String) {
			  blogPostsByBlog(blogId: $blogId, first: $first, after: $after) {
			    totalCount
			    pageInfo { hasNextPage endCursor }
			    edges { cursor node { id title created complete visible } }
			  }
			}""";

	private static final String EPISODES_PAGE = """
			query ($podcastId: Int, $first: Int, $after: String) {
			  podcastEpisodesByPodcast(podcastId: $podcastId, first: $first, after: $after) {
			    totalCount
			    pageInfo { hasNextPage endCursor }
			    edges { cursor node { id title created complete } }
			  }
			}""";

	private final JsonMapper json = JsonMapper.builder().build();

	@Autowired
	private WebApplicationContext context;

	@Autowired
	private MogulService mogulService;

	@Autowired
	private BlogService blogService;

	@Autowired
	private PodcastService podcastService;

	@Autowired
	private JdbcClient db;

	@Autowired
	private TransactionTemplate transactionTemplate;

	private WebTestClient owner;

	private WebTestClient intruder;

	private long blogId;

	private long podcastId;

	@BeforeAll
	void seed() {
		var mogul = this.transactionTemplate
			.execute(_ -> this.mogulService.login(OWNER, "newest-first-graphql-test", null, "Own", "Er"));
		this.transactionTemplate.executeWithoutResult(
				_ -> this.mogulService.login(INTRUDER, "newest-first-graphql-test", null, "In", "Truder"));
		this.blogId = this.blogService.createBlog(mogul.id(), "newest first", "lots of posts").id();
		// three posts to the minute, so that pages have to break ties by id, and big
		// ones, as real posts are
		this.db.sql("""
				insert into blog_post (blog_id, title, content, summary, created)
				select ?, 'post ' || i, repeat('x', 10000), 'a summary', now() - (i / 3) * interval '1 minute'
				from generate_series(1, ?) i""").params(this.blogId, POSTS).update();
		this.podcastId = this.podcastService.createPodcast(mogul.id(), "newest first").id();
		var draft = this.podcastService.createPodcastEpisodeDraft(mogul.id(), this.podcastId, "draft", "");
		this.db.sql("""
				insert into podcast_episode (podcast_id, title, description, graphic_managed_file_id, created)
				select pe.podcast_id, 'episode ' || i, repeat('y', 3000), pe.graphic_managed_file_id,
				       pe.created - ((i + 2) / 3) * interval '1 minute'
				from podcast_episode pe, generate_series(1, ?) i where pe.id = ?""")
			.params(EPISODES - 1, draft.id())
			.update();
		this.db.sql("analyze blog_post").update();
		this.db.sql("analyze podcast_episode").update();
		this.owner = this.client(OWNER);
		this.intruder = this.client(INTRUDER);
	}

	@Test
	void everyPostIsOnExactlyOnePageInOrder() {
		var expected = this.db.sql("select id from blog_post where blog_id = ? order by created desc, id desc")
			.param(this.blogId)
			.query(Long.class)
			.list();
		Assertions.assertEquals(POSTS, expected.size());
		var seen = this.walk(POSTS_PAGE, "blogPostsByBlog", Map.of("blogId", this.blogId), 100, POSTS);
		Assertions.assertEquals(expected, seen);
	}

	@Test
	void everyEpisodeIsOnExactlyOnePageInOrder() {
		var expected = this.db.sql("select id from podcast_episode where podcast_id = ? order by created desc, id desc")
			.param(this.podcastId)
			.query(Long.class)
			.list();
		Assertions.assertEquals(EPISODES, expected.size());
		// no first: the default page
		var seen = this.walk(EPISODES_PAGE, "podcastEpisodesByPodcast", Map.of("podcastId", this.podcastId), null,
				EPISODES);
		Assertions.assertEquals(expected, seen);
	}

	@Test
	void aPageCarriesOnFromARowDeletedSinceItWasFetched() {
		var first = this.page(this.owner, POSTS_PAGE, "blogPostsByBlog", Map.of("blogId", this.blogId, "first", 3));
		var edges = first.get("edges");
		var last = edges.get(2).get("node").get("id").asLong();
		var expectedNext = this.db.sql("""
				select id from blog_post where blog_id = ? order by created desc, id desc offset 3 limit 3""")
			.param(this.blogId)
			.query(Long.class)
			.list();
		var post = this.db.sql("select * from blog_post where id = ?").param(last).query().singleRow();
		this.db.sql("delete from blog_post where id = ?").param(last).update();
		try {
			var next = this.page(this.owner, POSTS_PAGE, "blogPostsByBlog", Map.of("blogId", this.blogId, "first", 3,
					"after", first.get("pageInfo").get("endCursor").asString()));
			Assertions.assertEquals(expectedNext, this.ids(next));
			Assertions.assertEquals(POSTS - 1, next.get("totalCount").asInt());
		} //
		finally {
			this.db.sql("""
					insert into blog_post (id, blog_id, title, content, summary, created)
					values (:id, :blog_id, :title, :content, :summary, :created)""").params(post).update();
		}
	}

	@Test
	void theNewestComeFirst() {
		var page = this.page(this.owner, EPISODES_PAGE, "podcastEpisodesByPodcast",
				Map.of("podcastId", this.podcastId, "first", 1));
		var newest = this.db
			.sql("select id from podcast_episode where podcast_id = ? order by created desc, id desc limit 1")
			.param(this.podcastId)
			.query(Long.class)
			.single();
		Assertions.assertEquals(List.of(newest), this.ids(page));
		Assertions.assertEquals("draft", page.get("edges").get(0).get("node").get("title").asString());
	}

	@Test
	void aPageIsAWalkDownTheIndexNotASortOfEveryRow() {
		var page = NewestFirst.of(50, null);
		var params = new ArrayList<>();
		params.add(this.blogId);
		params.addAll(page.params());
		var plan = String.join("\n",
				this.db
					.sql("explain select * from blog_post bp where bp.blog_id = ? " + page.sql("bp.created", "bp.id"))
					.params(params)
					.query(String.class)
					.list());
		Assertions.assertTrue(plan.contains("blog_post_blog_id_created_id_index"), plan);
		Assertions.assertFalse(plan.contains("Sort"), plan);
		var deep = NewestFirst.of(50, NewestFirst.cursor(new java.util.Date(), 1));
		params = new ArrayList<>();
		params.add(this.blogId);
		params.addAll(deep.params());
		plan = String.join("\n",
				this.db
					.sql("explain select * from blog_post bp where bp.blog_id = ? " + deep.sql("bp.created", "bp.id"))
					.params(params)
					.query(String.class)
					.list());
		Assertions.assertTrue(plan.contains("blog_post_blog_id_created_id_index"), plan);
		Assertions.assertFalse(plan.contains("Sort"), plan);
	}

	@Test
	void theCountIsOnlyTakenWhenAskedFor() {
		var response = this.execute(this.owner,
				"""
						query ($blogId: Int) { blogPostsByBlog(blogId: $blogId, first: 0) { totalCount pageInfo { hasNextPage } edges { cursor } } }""",
				Map.of("blogId", this.blogId));
		var page = response.get("data").get("blogPostsByBlog");
		Assertions.assertEquals(POSTS, page.get("totalCount").asInt());
		Assertions.assertTrue(page.get("edges").isEmpty());
		Assertions.assertTrue(page.get("pageInfo").get("hasNextPage").asBoolean());
	}

	@Test
	void aPageTooBigOrABadCursorIsRefused() {
		Assertions.assertFalse(
				this.errors(this.owner, POSTS_PAGE, Map.of("blogId", this.blogId, "first", NewestFirst.MAX_FIRST + 1))
					.isEmpty());
		Assertions.assertFalse(
				this.errors(this.owner, POSTS_PAGE, Map.of("blogId", this.blogId, "after", "not a cursor")).isEmpty());
	}

	@Test
	void anotherMogulCannotListMyPostsOrEpisodes() {
		Assertions.assertFalse(this.errors(this.intruder, POSTS_PAGE, Map.of("blogId", this.blogId)).isEmpty(),
				"my posts must not be listed for others");
		Assertions.assertFalse(this.errors(this.intruder, EPISODES_PAGE, Map.of("podcastId", this.podcastId)).isEmpty(),
				"my episodes must not be listed for others");
	}

	/** every id, a page at a time, checking each page's count, size and cursors */
	private List<Long> walk(String query, String field, Map<String, Object> variables, Integer first, int total) {
		var size = first == null ? NewestFirst.DEFAULT_FIRST : first;
		var seen = new LinkedHashSet<Long>();
		String after = null;
		var pages = 0;
		while (true) {
			var vars = new HashMap<>(variables);
			if (first != null)
				vars.put("first", first);
			if (after != null)
				vars.put("after", after);
			var page = this.page(this.owner, query, field, vars);
			pages++;
			Assertions.assertEquals(total, page.get("totalCount").asInt());
			var ids = this.ids(page);
			for (var id : ids)
				Assertions.assertTrue(seen.add(id), "#" + id + " was on two pages");
			var hasNext = page.get("pageInfo").get("hasNextPage").asBoolean();
			if (!hasNext)
				break;
			Assertions.assertEquals(size, ids.size(), "only the last page is short");
			var edges = page.get("edges");
			after = page.get("pageInfo").get("endCursor").asString();
			Assertions.assertEquals(edges.get(edges.size() - 1).get("cursor").asString(), after);
		}
		Assertions.assertEquals((total + size - 1) / size, pages);
		return new ArrayList<>(seen);
	}

	private List<Long> ids(JsonNode page) {
		var ids = new ArrayList<Long>();
		for (var edge : page.get("edges"))
			ids.add(edge.get("node").get("id").asLong());
		return ids;
	}

	private JsonNode page(WebTestClient client, String query, String field, Map<String, Object> variables) {
		var response = this.execute(client, query, variables);
		Assertions.assertTrue(response.path("errors").isMissingNode(), response.toString());
		return response.get("data").get(field);
	}

	private JsonNode errors(WebTestClient client, String query, Map<String, Object> variables) {
		var errors = this.execute(client, query, variables).path("errors");
		return errors.isMissingNode() ? this.json.createArrayNode() : errors;
	}

	private JsonNode execute(WebTestClient client, String query, Map<String, Object> variables) {
		var body = client.post()
			.contentType(MediaType.APPLICATION_JSON)
			.bodyValue(Map.of("query", query, "variables", variables))
			.exchange()
			.expectStatus()
			.isOk()
			.expectBody(byte[].class)
			.returnResult()
			.getResponseBody();
		return this.json.readTree(body);
	}

	private WebTestClient client(String subject) {
		var mockMvc = MockMvcBuilders.webAppContextSetup(this.context)
			.apply(springSecurity())
			.defaultRequest(post("/graphql").with(jwt().jwt(j -> j.subject(subject))))
			.build();
		return MockMvcWebTestClient.bindTo(mockMvc)
			.baseUrl("/graphql")
			.codecs(c -> c.defaultCodecs().maxInMemorySize(16 * 1024 * 1024))
			.build();
	}

}
