package com.joshlong.mogul.api.ayrshare;

import com.joshlong.mogul.api.PublisherPlugin.PublisherSetting;
import com.joshlong.mogul.api.settings.SettingDefinition;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestClient;

import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.jsonPath;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

/**
 * an X account on Premium takes posts of up to 25,000 characters, but X doesn't say which
 * accounts are, so it's an opt-in on the Ayrshare settings page.
 */
class TwitterLongPostTest {

	private static final String RESPONSE = """
			{ "status": "success", "postIds": [
			  { "status": "success", "id": "1", "postUrl": "https://x.com/i/1", "platform": "twitter" } ] }
			""";

	@Test
	void onlyAPremiumAccountsLongPostGoesOutAsALongPost() {
		var longPost = "x".repeat(281);
		assertTrue(AbstractAyrsharePublisherPlugin.isTwitterLongPost(longPost, true));
		assertFalse(AbstractAyrsharePublisherPlugin.isTwitterLongPost(longPost, false));
		assertFalse(AbstractAyrsharePublisherPlugin.isTwitterLongPost("x".repeat(280), true));
		assertFalse(AbstractAyrsharePublisherPlugin.isTwitterLongPost(null, true));
		// 280 emoji are 560 chars in java, but 280 characters as far as the limit goes
		assertFalse(AbstractAyrsharePublisherPlugin.isTwitterLongPost("😀".repeat(280), true));
	}

	@Test
	void theOptInIsACheckboxThatStartsOff() {
		var setting = PublisherSetting.bool(AyrshareConstants.TWITTER_PREMIUM, false);
		assertEquals(PublisherSetting.Type.BOOLEAN, setting.type());
		assertEquals("false", setting.defaultValue());
		assertFalse(setting.required());
		// and the settings that were always there are still secrets
		assertEquals(PublisherSetting.Type.SECRET, new PublisherSetting(true, "ayrshareKey").type());
		// the settings page knows each of them by the same name
		for (var type : PublisherSetting.Type.values())
			assertEquals(type.name(), SettingDefinition.Type.valueOf(type.name()).name());
	}

	@Test
	void aLongPostAsksAyrshareForOne() {
		post(ctx -> ctx.twitterLongPost(true),
				server -> server.expect(requestTo("https://api.ayrshare.com/api/post"))
					.andExpect(method(HttpMethod.POST))
					.andExpect(jsonPath("$.twitterOptions.longPost").value(true))
					.andRespond(withSuccess(RESPONSE, MediaType.APPLICATION_JSON)));
	}

	@Test
	void anyOtherPostSaysNothingAboutIt() {
		post(ctx -> {
		}, server -> server.expect(requestTo("https://api.ayrshare.com/api/post"))
			.andExpect(jsonPath("$.twitterOptions").doesNotExist())
			.andRespond(withSuccess(RESPONSE, MediaType.APPLICATION_JSON)));
	}

	private static void post(Consumer<PostContext> context, Consumer<MockRestServiceServer> expectations) {
		var builder = RestClient.builder();
		var server = MockRestServiceServer.bindTo(builder).build();
		expectations.accept(server);
		var response = new Ayrshare("key", builder).post("hello", new Platform[] { Platform.X }, context);
		server.verify();
		assertEquals(Response.Status.SUCCESS, response.status());
	}

}
