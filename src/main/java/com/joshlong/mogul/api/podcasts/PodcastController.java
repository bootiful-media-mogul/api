package com.joshlong.mogul.api.podcasts;

import com.joshlong.mogul.api.Connection;
import com.joshlong.mogul.api.NewestFirst;
import com.joshlong.mogul.api.Transcript;
import com.joshlong.mogul.api.cleanvoice.CleanvoiceSettings;
import com.joshlong.mogul.api.compositions.Composition;
import com.joshlong.mogul.api.managedfiles.ManagedFile;
import com.joshlong.mogul.api.media.AudioWaveformComputedEvent;
import com.joshlong.mogul.api.media.MediaNormalizationFailedEvent;
import com.joshlong.mogul.api.media.MediaNormalizedEvent;
import com.joshlong.mogul.api.mogul.MogulService;
import com.joshlong.mogul.api.notifications.NotificationEvent;
import com.joshlong.mogul.api.podcasts.publication.PodcastEpisodePublicationWaitingForCleaningEvent;
import com.joshlong.mogul.api.notifications.NotificationEvents;
import com.joshlong.mogul.api.transcripts.TranscriptService;
import com.joshlong.mogul.utils.DateUtils;
import com.joshlong.mogul.utils.JsonUtils;
import graphql.schema.DataFetchingEnvironment;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.aot.hint.annotation.RegisterReflectionForBinding;
import org.springframework.graphql.data.method.annotation.*;
import org.springframework.modulith.events.ApplicationModuleListener;
import org.springframework.stereotype.Controller;
import org.springframework.util.Assert;

import java.time.OffsetDateTime;
import java.util.*;
import java.util.stream.Collectors;

@Controller
@RegisterReflectionForBinding({ Map.class, KeptRange.class, SegmentFilters.class, Connection.class,
		Connection.Edge.class, Connection.PageInfo.class })
class PodcastController {

	private final Logger log = LoggerFactory.getLogger(getClass());

	private final MogulService mogulService;

	private final PodcastService podcastService;

	private final TranscriptService transcriptService;

	private final CleanvoiceSettings cleanvoiceSettings;

	PodcastController(MogulService mogulService, PodcastService podcastService, TranscriptService transcriptService,
			CleanvoiceSettings cleanvoiceSettings) {
		this.mogulService = mogulService;
		this.podcastService = podcastService;
		this.transcriptService = transcriptService;
		this.cleanvoiceSettings = cleanvoiceSettings;
	}

	@QueryMapping
	Connection<Episode> podcastEpisodesByPodcast(@Argument Long podcastId, @Argument @Nullable Integer first,
			@Argument @Nullable String after, DataFetchingEnvironment dataFetchingEnvironment) {
		this.ownedPodcast(podcastId);
		var page = NewestFirst.of(first, after);
		// the managed files, for the whole page at once, only for a client that shows
		// them
		var deep = isFieldRequested(dataFetchingEnvironment, "edges/node/graphic")
				|| isFieldRequested(dataFetchingEnvironment, "edges/node/producedAudio");
		var episodes = this.podcastService.getNewestPodcastEpisodes(podcastId, page, deep);
		// counted only when asked for: a client counts once, on its first page
		var totalCount = isFieldRequested(dataFetchingEnvironment, "totalCount")
				? this.podcastService.countPodcastEpisodes(podcastId) : null;
		return page.connection(episodes, Episode::created, Episode::id, totalCount);
	}

	private boolean isFieldRequested(DataFetchingEnvironment env, String fieldName) {
		return env.getSelectionSet().contains(fieldName);
	}

	@MutationMapping
	boolean movePodcastEpisodeSegmentDown(@Argument Long podcastEpisodeId, @Argument Long podcastEpisodeSegmentId) {
		this.ownedEpisode(podcastEpisodeId);
		this.ownedSegment(podcastEpisodeSegmentId);
		this.podcastService.movePodcastEpisodeSegmentDown(podcastEpisodeId, podcastEpisodeSegmentId);
		return true;
	}

	@MutationMapping
	boolean movePodcastEpisodeSegmentUp(@Argument Long podcastEpisodeId, @Argument Long podcastEpisodeSegmentId) {
		this.ownedEpisode(podcastEpisodeId);
		this.ownedSegment(podcastEpisodeSegmentId);
		this.podcastService.movePodcastEpisodeSegmentUp(podcastEpisodeId, podcastEpisodeSegmentId);
		return true;
	}

	@SchemaMapping
	Collection<Episode> episodes(Podcast podcast) {
		return podcastService.getPodcastEpisodesByPodcast(podcast.id(), false);
	}

	@MutationMapping
	boolean updatePodcastEpisode(@Argument Long podcastEpisodeId, @Argument String title, @Argument String description,
			@Argument OffsetDateTime created) {
		this.ownedEpisode(podcastEpisodeId);
		this.podcastService.updatePodcastEpisodeDetails(podcastEpisodeId, title, description,
				DateUtils.toDate(created));
		return true;
	}

	@QueryMapping
	Episode podcastEpisodeById(@Argument Long podcastEpisodeId) {
		return this.ownedEpisode(podcastEpisodeId);
	}

	@QueryMapping
	Segment podcastEpisodeSegmentById(@Argument Long podcastEpisodeSegmentId) {
		return this.podcastService.getPodcastEpisodeSegmentById(this.mogulService.getCurrentMogul().id(),
				podcastEpisodeSegmentId);
	}

	@MutationMapping
	boolean editPodcastEpisodeSegment(@Argument Long podcastEpisodeSegmentId, @Argument List<KeptRange> kept,
			@Argument SegmentFilters filters, @Argument List<String> restored) {
		this.podcastService.editPodcastEpisodeSegment(this.mogulService.getCurrentMogul().id(), podcastEpisodeSegmentId,
				kept, filters, restored == null ? Set.of() : new HashSet<>(restored));
		return true;
	}

	@MutationMapping
	boolean cleanPodcastEpisodeSegment(@Argument Long podcastEpisodeSegmentId) {
		this.podcastService.cleanPodcastEpisodeSegment(this.mogulService.getCurrentMogul().id(),
				podcastEpisodeSegmentId);
		return true;
	}

	@SchemaMapping
	Boolean cleaned(Segment segment) {
		return segment.cleaned();
	}

	@SchemaMapping
	Boolean cleaning(Segment segment) {
		return segment.cleaning();
	}

	@SchemaMapping
	ManagedFile cleanedAudio(Segment segment) {
		return segment.cleaned() ? segment.cleanedAudio() : null;
	}

	@SchemaMapping
	String detections(Segment segment) {
		return segment.cleaned() ? segment.detections() : null;
	}

	@SchemaMapping
	Boolean cleanable(Segment segment) {
		return segment.audio() != null && segment.audio().written() && !segment.cleaning()
				&& this.cleanvoiceSettings.configured(segment.audio().mogulId());
	}

	@SchemaMapping
	SegmentFilters filters(Segment segment) {
		if (segment.filters() != null)
			return segment.filters();
		if (!segment.cleaned())
			return SegmentFilters.OFF;
		return this.cleanvoiceSettings.applyDefaultFilters(segment.audio().mogulId()) ? SegmentFilters.ON
				: SegmentFilters.OFF;
	}

	@SchemaMapping
	List<String> restored(Segment segment) {
		return segment.restored() == null ? List.of() : segment.restored().stream().sorted().toList();
	}

	@MutationMapping
	boolean requestPodcastEpisodeSegmentWaveform(@Argument Long podcastEpisodeSegmentId) {
		this.podcastService.requestPodcastEpisodeSegmentWaveform(this.mogulService.getCurrentMogul().id(),
				podcastEpisodeSegmentId);
		return true;
	}

	@MutationMapping
	Long createPodcastEpisodeSegment(@Argument Long podcastEpisodeId) {
		this.ownedEpisode(podcastEpisodeId);
		var mogul = this.mogulService.getCurrentMogul().id();
		var segment = this.podcastService.createPodcastEpisodeSegment(mogul, podcastEpisodeId, "", 0);
		return segment.id();
	}

	@SchemaMapping
	OffsetDateTime created(Podcast podcast) {
		return DateUtils.forDate(podcast.created());
	}

	@SchemaMapping
	OffsetDateTime created(Episode episode) {
		return DateUtils.forDate(episode.created());
	}

	@QueryMapping
	Podcast podcastById(@Argument Long podcastId) {
		return this.ownedPodcast(podcastId);
	}

	@QueryMapping
	Collection<Podcast> podcasts() {
		var currentMogul = this.mogulService.getCurrentMogul();
		return this.podcastService.getAllPodcastsByMogul(currentMogul.id());
	}

	@MutationMapping
	boolean deletePodcastEpisode(@Argument Long podcastEpisodeId) {
		this.ownedEpisode(podcastEpisodeId);
		this.podcastService.deletePodcastEpisode(podcastEpisodeId);
		return true;
	}

	@MutationMapping
	boolean deletePodcastEpisodeSegment(@Argument Long podcastEpisodeSegmentId) {
		this.ownedSegment(podcastEpisodeSegmentId);
		this.podcastService.deletePodcastEpisodeSegment(podcastEpisodeSegmentId);
		return true;
	}

	@MutationMapping
	Episode createPodcastEpisodeDraft(@Argument Long podcastId, @Argument String title, @Argument String description) {
		var mogulId = this.mogulService.getCurrentMogul().id();
		return this.podcastService.createPodcastEpisodeDraft(mogulId, podcastId, title, description);
	}

	@MutationMapping
	boolean deletePodcast(@Argument Long podcastId) {
		var podcast = this.podcastService.getPodcastById(podcastId);
		Assert.notNull(podcast, "the podcast is null");
		var mogulId = podcast.mogulId();
		this.mogulService.assertAuthorizedMogul(mogulId);
		var podcasts = this.podcastService.getAllPodcastsByMogul(mogulId);
		Assert.state(!podcasts.isEmpty() && podcasts.size() - 1 > 0,
				"you must have at least one active, non-deleted podcast");
		this.podcastService.deletePodcast(podcast.id());
		return true;
	}

	@BatchMapping
	Map<Episode, List<Segment>> segments(List<Episode> episodes) {
		var epIds = episodes.stream().map(Episode::id).collect(Collectors.toSet());
		var allEpisodeSegments = this.podcastService.getPodcastEpisodeSegmentsByEpisodes(epIds);
		// key off the episode instances we were handed. re-reading the episodes and
		// keying off *those* meant that any drift between the stored copy and the
		// parent instance -- Episode is a record, so equality is every field -- built a
		// map the batch loader couldn't match, and every segments field silently
		// resolved to null. it was also a query for something we already had.
		var map = new LinkedHashMap<Episode, List<Segment>>();
		for (var episode : episodes)
			map.put(episode, allEpisodeSegments.get(episode.id()));

		for (var ep : map.entrySet()) {
			if (ep.getValue() == null) {
				// an episode is meant to always have at least one segment. throwing here
				// failed the entire query, not just this field, so a single episode left
				// segment-less took its whole podcast page down. report it and render
				// the episode empty instead.
				this.log.warn("no segments found for episode id #{}, and there should be at least one",
						ep.getKey().id());
				ep.setValue(new ArrayList<>());
				continue;
			}
			ep.getValue().sort(Comparator.comparingInt(Segment::order));
		}
		return map;
	}

	@SchemaMapping
	Composition titleComposition(Episode episode) {
		return this.podcastService.getPodcastEpisodeTitleComposition(episode.id());
	}

	@SchemaMapping
	Composition descriptionComposition(Episode episode) {
		return this.podcastService.getPodcastEpisodeDescriptionComposition(episode.id());
	}

	@MutationMapping
	boolean updatePodcast(@Argument Long podcastId, @Argument String title) {
		this.ownedPodcast(podcastId);
		this.podcastService.updatePodcast(podcastId, title);
		return true;
	}

	// every operation that takes an id checks that it's the signed-in mogul's, before
	// doing anything: ids are sequential, so they're easy to guess

	private Podcast ownedPodcast(Long podcastId) {
		var mogulId = this.mogulService.getCurrentMogul().id();
		var podcast = podcastId == null ? null : this.podcastService.getPodcastById(podcastId);
		Assert.state(podcast != null && mogulId.equals(podcast.mogulId()),
				() -> "there is no podcast #" + podcastId + " for mogul #" + mogulId);
		return podcast;
	}

	private Episode ownedEpisode(Long episodeId) {
		var episode = episodeId == null ? null : this.podcastService.getPodcastEpisodeById(episodeId);
		Assert.state(episode != null, () -> "there is no podcast episode #" + episodeId);
		this.ownedPodcast(episode.podcastId());
		return episode;
	}

	private void ownedSegment(Long segmentId) {
		// asserts that the segment is the mogul's
		this.podcastService.getPodcastEpisodeSegmentById(this.mogulService.getCurrentMogul().id(), segmentId);
	}

	@MutationMapping
	Podcast createPodcast(@Argument String title) {
		return this.podcastService.createPodcast(this.mogulService.getCurrentMogul().id(), title);
	}

	@ApplicationModuleListener
	void podcastCreatedEventNotifyingListener(PodcastCreatedEvent event) {
		this.doNotify(event, event.podcast());
	}

	@ApplicationModuleListener
	void podcastDeletedEventNotifyingListener(PodcastDeletedEvent event) {
		this.doNotify(event, event.podcast());
	}

	@ApplicationModuleListener
	void podcastUpdatedEventNotifyingListener(PodcastUpdatedEvent event) {
		this.doNotify(event, event.podcast());
	}

	private void doNotify(Object event, Podcast podcast) {
		var ne = NotificationEvent.visibleNotificationEventFor(podcast.mogulId(), event, Long.toString(podcast.id()),
				podcast.title());
		NotificationEvents.notify(ne);
	}

	@BatchMapping
	Map<Episode, Float> duration(List<Episode> episodes) {
		var episodeIds = episodes.stream().map(Episode::id).collect(Collectors.toSet());
		var durations = this.podcastService.getPodcastEpisodeDurationsByEpisodes(episodeIds);
		var map = new LinkedHashMap<Episode, Float>();
		for (var episode : episodes)
			map.put(episode, durations.getOrDefault(episode.id(), 0L).floatValue());
		return map;
	}

	@ApplicationModuleListener
	void broadcastPodcastEpisodeCompletionEventToClients(PodcastEpisodeCompletedEvent podcastEpisodeCompletedEvent) {
		var episode = podcastEpisodeCompletedEvent.episode();
		var id = episode.id();
		try {
			var map = Map.of("episodeId", id, "complete", episode.complete());
			var json = JsonUtils.write(map);
			var notificationEvent = NotificationEvent.systemNotificationEventFor(podcastEpisodeCompletedEvent.mogulId(),
					podcastEpisodeCompletedEvent, Long.toString(episode.id()), json);
			NotificationEvents.notify(notificationEvent);
		} //
		catch (Exception e) {
			this.log.warn("experienced an exception when trying to emit "
					+ "a podcast completed event for podcast episode id # {}", id);
		} //
	}

	@ApplicationModuleListener
	void onMediaNormalizedEvent(MediaNormalizedEvent mediaNormalizedEvent) {
		var context = mediaNormalizedEvent.context();
		if (!context.containsKey(DefaultPodcastService.PODCAST_EPISODE_CONTEXT_KEY)
				|| !context.containsKey(DefaultPodcastService.PODCAST_EPISODE_SEGMENT_CONTEXT_KEY))
			return;
		var episodeId = context.get(DefaultPodcastService.PODCAST_EPISODE_CONTEXT_KEY);
		var segmentId = context.get(DefaultPodcastService.PODCAST_EPISODE_SEGMENT_CONTEXT_KEY);
		var duration = context.getOrDefault(MediaNormalizedEvent.DURATION_IN_MILLISECONDS, 0L);
		try {
			var json = JsonUtils.write(Map.of(//
					"episodeId", episodeId, //
					"segmentId", segmentId, //
					MediaNormalizedEvent.DURATION_IN_MILLISECONDS, duration));
			var notificationEvent = NotificationEvent.systemNotificationEventFor(mediaNormalizedEvent.in().mogulId(),
					mediaNormalizedEvent, Long.toString((Long) segmentId), json);
			NotificationEvents.notify(notificationEvent);
		} //
		catch (Exception e) {
			this.log.warn("couldn't emit a media normalized notification for podcast episode segment # {}", segmentId,
					e);
		}
	}

	@ApplicationModuleListener
	void onSegmentCleaningStarted(PodcastEpisodeSegmentCleaningStartedEvent event) {
		this.notifyAboutSegment(event.mogulId(), event, event.episodeId(), event.segmentId(), Map.of(), false);
	}

	@ApplicationModuleListener
	void onPublicationWaitingForCleaning(PodcastEpisodePublicationWaitingForCleaningEvent event) {
		try {
			NotificationEvents.notify(NotificationEvent.visibleNotificationEventFor(event.mogulId(), event,
					String.valueOf(event.episodeId()), JsonUtils.write(Map.of("episodeId", event.episodeId()))));
		} //
		catch (Exception e) {
			this.log.warn("couldn't say that episode #{} is waiting for cleaning", event.episodeId(), e);
		}
	}

	@ApplicationModuleListener
	void onSegmentCleaned(PodcastEpisodeSegmentCleanedEvent event) {
		this.notifyAboutSegment(event.mogulId(), event, event.episodeId(), event.segmentId(), Map.of(), false);
	}

	/**
	 * a modal when the mogul has to do something about it -- a key cleanvoice won't take,
	 * an account out of credit -- and a toaster otherwise: the segment falls back to its
	 * upload on its own.
	 */
	@ApplicationModuleListener
	void onSegmentCleaningFailed(PodcastEpisodeSegmentCleaningFailedEvent event) {
		this.notifyAboutSegment(event.mogulId(), event, event.episodeId(), event.segmentId(),
				Map.of("reason", String.valueOf(event.reason()), "actionRequired", event.actionRequired()),
				event.actionRequired());
	}

	private void notifyAboutSegment(Long mogulId, Object event, Long episodeId, Long segmentId,
			Map<String, Object> extra, boolean modal) {
		try {
			var payload = new HashMap<String, Object>(extra);
			payload.put("episodeId", episodeId);
			payload.put("segmentId", segmentId);
			var json = JsonUtils.write(payload);
			var key = String.valueOf(segmentId);
			NotificationEvents.notify(modal ? NotificationEvent.modalNotificationEventFor(mogulId, event, key, json)
					: NotificationEvent.visibleNotificationEventFor(mogulId, event, key, json));
		} //
		catch (Exception e) {
			this.log.warn("couldn't emit a {} notification for podcast episode segment #{}",
					event.getClass().getSimpleName(), segmentId, e);
		}
	}

	@ApplicationModuleListener
	void onAudioWaveformComputedEvent(AudioWaveformComputedEvent event) {
		var outcome = new HashMap<String, Object>();
		outcome.put("success", event.success());
		if (!event.success())
			outcome.put("error", event.error());
		this.notifySegmentClients(event.in().mogulId(), event, event.context(), outcome);
	}

	@ApplicationModuleListener
	void onMediaNormalizationFailedEvent(MediaNormalizationFailedEvent event) {
		this.notifySegmentClients(event.in().mogulId(), event, event.context(), Map.of("error", event.error()));
	}

	/**
	 * tells the clients about something that happened to one segment, keyed by its id,
	 * with the episode and segment ids in the context like the media normalized
	 * notification.
	 */
	private void notifySegmentClients(Long mogulId, Object event, Map<String, Object> context,
			Map<String, Object> extra) {
		if (!context.containsKey(DefaultPodcastService.PODCAST_EPISODE_CONTEXT_KEY)
				|| !context.containsKey(DefaultPodcastService.PODCAST_EPISODE_SEGMENT_CONTEXT_KEY))
			return;
		var segmentId = context.get(DefaultPodcastService.PODCAST_EPISODE_SEGMENT_CONTEXT_KEY);
		try {
			var payload = new HashMap<String, Object>(extra);
			payload.put("episodeId", context.get(DefaultPodcastService.PODCAST_EPISODE_CONTEXT_KEY));
			payload.put("segmentId", segmentId);
			NotificationEvents.notify(NotificationEvent.systemNotificationEventFor(mogulId, event,
					String.valueOf(segmentId), JsonUtils.write(payload)));
		} //
		catch (Exception e) {
			this.log.warn("couldn't emit a {} notification for podcast episode segment #{}",
					event.getClass().getSimpleName(), segmentId, e);
		}
	}

	@BatchMapping
	Map<Segment, Transcript> transcript(List<Segment> segments) {
		var mogul = this.mogulService.getCurrentMogul();
		var transcripts = this.transcriptService.transcripts(mogul.id(), segments);
		var map = new LinkedHashMap<Segment, Transcript>();
		for (var segment : segments)
			map.put(segment, transcripts.get(segment));
		return map;
	}

}
