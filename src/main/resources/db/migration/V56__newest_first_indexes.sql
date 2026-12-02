-- the studio's lists and the clip apps' pickers page through a blog's posts and a podcast's
-- episodes newest first, by (created, id) (see NewestFirst). these indexes let each page
-- start where the last one ended instead of sorting every row, and they serve the counts and
-- the foreign keys too, so the single-column indexes they replace go.
create index if not exists blog_post_blog_id_created_id_index on blog_post (blog_id, created desc, id desc);
drop index if exists blog_post_blog_id_index;

create index if not exists podcast_episode_podcast_id_created_id_index on podcast_episode (podcast_id, created desc, id desc);
drop index if exists podcast_episode_podcast_id_index;
